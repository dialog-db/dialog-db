//! A view, a rule whose value is markup, kept on a real branch: a select
//! of it is the subscription of its shape, each of its chains one of the
//! engine's level subscriptions, polled after each commit. The frames it
//! gives are turned into edits by a mount, and the edits drawn on a page
//! held as HTML text, on a page whose operations are recorded, and folded
//! into the value they make; after every step the page held is the page
//! drawn afresh from the branch, `Live::once`, and the value folded is
//! the select asked again.
//!
//! The documents declare each attribute a view reads as a claim and
//! write its facts.

#![allow(deprecated)]

use anyhow::Result;
use dialog_html::wire::{WireHost, WireOp};
use dialog_html::{HtmlMount, HtmlNode, StringHost};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::leveled::Leveled;
use dialog_notation::view::mount::{Broadcast, LevelRow, Mount, TextLog};
use dialog_notation::view::places::Places;
use dialog_notation::view::shape::{Shape, ShapeError, Subscription, ValueHost};
use dialog_notation::{Analyzer, Error, Step, Syntax};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A list with a name, and its to-dos, each with a title and a state,
/// and the claims a view reads them by.
const CONCEPTS: &str = r#"
    (concept :list/name :the xyz.list/name :as text)
    (concept :todo/list :the xyz.todo/list :as entity)
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/state :the xyz.todo/state :as #[:open :done])"#;

/// The card of a list: its name, and an item a to-do, each a view of its
/// own, the card placing each item in a repeat.
const CARD: &str = r#"
    (concept :todo/item :the app.todo/item :as {:html any})
    (view/html (?t :todo/item ?item)
      (?t :todo/title ?title :todo/state ?s)
      (?item = [:li {:class ?s :id ?t} ?title]))
    (concept :list/card :the app.list/card :as {:html any})
    (view/html (?l :list/card ?card)
      (?l :list/name ?name)
      (?t :todo/list ?l)
      (?t :todo/item {:html ?item})
      (?card = [:article
                 [:h2 ?name]
                 [:ul ... (distinct ?item)]]))"#;

fn analyzer() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

/// The subscription `asked` checks to, after `documents`.
fn subscription_of(documents: &[&str], asked: &str) -> Result<Subscription> {
    let mut analyzer = analyzer()?;
    let text = documents.join("\n");
    let checked = check(&analyzer, &text);
    analyzer.applied(&checked);
    let refused: Vec<String> = checked
        .refusals()
        .map(|refused| refused.message.clone())
        .collect();
    assert!(refused.is_empty(), "{refused:?}");
    let checked = check(&analyzer, asked);
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("{asked} is no select of a view: {:?}", checked.steps()))
}

/// Why `asked`, after `documents`, is refused at check: the first
/// refusal, which names only what its author wrote.
fn refusal(documents: &[&str], asked: &str) -> Error {
    let text = format!("{}\n{asked}", documents.join("\n"));
    let checked = check(&analyzer().expect("an analyzer"), &text);
    let refused = checked
        .refusals()
        .next()
        .unwrap_or_else(|| panic!("{asked} was not refused"));
    // What a view's author is told names only what they wrote.
    session::spoken(&text, &refused.message);
    refused
        .refusal
        .clone()
        .unwrap_or_else(|| Error::Refused(refused.message.clone()))
}

/// Write a document to the branch.
async fn write(notebook: &mut Notebook, text: &str) -> Result<()> {
    let (_, diagnostics) = notebook.submit(text).await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(())
}

/// Whether `form` writes data: an `assert` or a `retract` of facts alone,
/// with no premise. One with premises is a rule, which a sketch's
/// definitions keep.
fn writes(form: &dialog_notation::Form) -> bool {
    matches!(form.head(), Some("assert" | "retract"))
        && form
            .as_application()
            .is_some_and(|(_, parts)| parts.len() == 1)
}

/// The writes of `text`, each an `assert` or a `retract` with no premise.
fn written(text: &str) -> Result<String> {
    Ok(dialog_notation::read(text)?
        .iter()
        .filter(|form| writes(form))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n"))
}

/// The forms of a document, its writes kept or not.
fn forms_of(text: &str, keep: bool) -> Result<String> {
    let forms = dialog_notation::read(text)?;
    Ok(forms
        .iter()
        .filter(|form| keep || !writes(form))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n"))
}

/// What one step of a page did: each edit the mount gave, as the text
/// log says it, `insert list:home/todo:1`, and each operation the page
/// was given, as [`said`] says it.
#[derive(Debug, Default, PartialEq)]
struct Stepped {
    edits: Vec<String>,
    ops: Vec<String>,
    /// For each insert, where it goes among its siblings: `after K`, the
    /// key of the sibling it follows, or `first`.
    placed: Vec<String>,
    /// The events each element the page was given binds.
    bound: Vec<dialog_html::Binding>,
}

/// The events the elements `ops` create or set bind.
fn bound(ops: &[WireOp]) -> Vec<dialog_html::Binding> {
    ops.iter()
        .filter_map(|op| match op {
            WireOp::Create {
                node: HtmlNode::Element { events, .. },
                ..
            }
            | WireOp::Set {
                node: HtmlNode::Element { events, .. },
                ..
            } => Some(events.clone()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// Where each insert of `edits` goes among its siblings: `after K` or
/// `first`.
fn placed(edits: &[dialog_notation::view::mount::Edit]) -> Vec<String> {
    edits
        .iter()
        .filter_map(|edit| match edit {
            dialog_notation::view::mount::Edit::Insert { after, .. } => Some(match after {
                None => "first".to_string(),
                Some(key) => format!(
                    "after {}",
                    key.values()
                        .iter()
                        .map(|(_, value)| match value {
                            Some(dialog_corpus::Value::String(text)) => text.clone(),
                            Some(dialog_corpus::Value::Entity(entity)) => entity.to_string(),
                            Some(other) => format!("{other:?}"),
                            None => "_".into(),
                        })
                        .collect::<Vec<_>>()
                        .join(",")
                ),
            }),
            _ => None,
        })
        .collect()
}

/// An operation on a page, said short: `create`, `place`, `remove`,
/// `text "Chores"` for a text set, and `attributes li class=done` for an
/// element's attributes set.
fn said(op: &WireOp) -> String {
    match op {
        WireOp::Begin { .. } => "begin".into(),
        WireOp::Create { .. } => "create".into(),
        WireOp::Place { .. } => "place".into(),
        WireOp::Remove { .. } => "remove".into(),
        WireOp::Set {
            node: HtmlNode::Text(text),
            ..
        } => format!("text {text:?}"),
        WireOp::Set {
            node: HtmlNode::Element {
                tag, attributes, ..
            },
            ..
        } => format!(
            "attributes {tag} {}",
            attributes
                .iter()
                .map(|(name, value)| format!("{name}={}", value.as_deref().unwrap_or("-")))
                .collect::<Vec<_>>()
                .join(" ")
        ),
    }
}

/// What a step did to the page, by its kind: `insert` where it created a
/// node, `remove` where it removed one, `text` where it set a text and
/// `attribute` where it set an element's attributes.
fn kind(stepped: &Stepped) -> Vec<&'static str> {
    let mut kinds = Vec::new();
    for op in &stepped.ops {
        let kind = match op.split(' ').next() {
            Some("create") => "insert",
            Some("remove") => "remove",
            Some("text") => "text",
            Some("attributes") => "attribute",
            _ => continue,
        };
        if kinds.last() != Some(&kind) {
            kinds.push(kind);
        }
    }
    kinds
}

/// A view's select kept on a notebook's branch: its levels, the mount
/// of their frames, and what the mount's edits are applied to.
struct Page {
    subscription: Subscription,
    leveled: Leveled,
    mount: Mount,
    log: TextLog,
    html: HtmlMount<StringHost>,
    wire: HtmlMount<WireHost>,
    value: ValueHost,
    /// After each step, how many times each level was evaluated whole.
    evaluated: Vec<Evaluated>,
}

/// For each chain and each of its levels, how many times it was
/// evaluated whole.
type Evaluated = Vec<Vec<usize>>;

impl Page {
    /// The select `asked` of a view of `documents`, kept on `notebook`'s
    /// branch: nothing is drawn until its first step.
    fn new(notebook: &Notebook, documents: &[&str], asked: &str) -> Result<Page> {
        let subscription = subscription_of(documents, asked)?;
        let leveled = Live::new(notebook.branch.clone()).watch(&subscription)?;
        let mount = Mount::new(leveled.chains().to_vec())?;
        let places = || Places::shaped(&subscription.shaped, &dialog_html::policies());
        let mut wire = HtmlMount::new(WireHost::new(), places()?)?;
        wire.host_mut().take();
        Ok(Page {
            html: HtmlMount::new(StringHost::default(), places()?)?,
            wire,
            value: subscription.shaped.host(),
            log: TextLog::default(),
            evaluated: Vec::new(),
            mount,
            leveled,
            subscription,
        })
    }

    /// What changed on the branch since the last step, applied: the
    /// page held is the page drawn afresh, and the value folded is the
    /// select asked again.
    async fn step(&mut self, notebook: &Notebook) -> Result<Stepped> {
        notebook.branch.refresh(&notebook.operator).await?;
        let edits = self
            .mount
            .apply(self.leveled.poll(&notebook.operator).await?)?;
        let logged = self.log.lines().len();
        self.log.apply(&edits)?;
        self.html.apply(&edits)?;
        self.wire.apply(&edits)?;
        self.value.apply(&edits)?;
        let live = Live::new(notebook.branch.clone());
        let (places, frame) = live
            .once(
                &self.subscription,
                &dialog_html::policies(),
                &notebook.operator,
            )
            .await?;
        assert_eq!(
            self.html(),
            dialog_html::render(places, frame)?,
            "the page held is the page drawn afresh"
        );
        let mut folded: Vec<String> = self
            .subscription
            .rows(&self.value)
            .iter()
            .map(ToString::to_string)
            .collect();
        let mut asked: Vec<String> = self
            .subscription
            .answer(&live, &notebook.operator)
            .await?
            .iter()
            .map(ToString::to_string)
            .collect();
        folded.sort();
        asked.sort();
        assert_eq!(folded, asked, "the value folded is the select asked again");
        self.evaluated.push(self.evaluations());
        let ops = self.wire.host_mut().take();
        Ok(Stepped {
            edits: self.log.lines()[logged..].to_vec(),
            ops: ops.iter().map(said).collect(),
            placed: placed(&edits),
            bound: bound(&ops),
        })
    }

    /// The page held, as HTML text.
    fn html(&self) -> String {
        self.html.host().html()
    }

    /// For each chain and each of its levels, how many times it was
    /// evaluated whole.
    fn evaluations(&self) -> Evaluated {
        self.leveled
            .counts()
            .iter()
            .map(|levels| levels.iter().map(|level| level.recomputes).collect())
            .collect()
    }
}

/// The to-dos the card shows, `(state, title)` of each `li`, in order.
fn shown_items(html: &str) -> Vec<(String, String)> {
    html.split("<li class=\"")
        .skip(1)
        .filter_map(|rest| {
            let (attributes, rest) = rest.split_once("\">")?;
            let (state, _) = attributes.split_once('"')?;
            let (title, _) = rest.split_once("</li>")?;
            Some((state.to_string(), title.to_string()))
        })
        .collect()
}

/// The to-dos of `list:home`, `(state, title)` of each, asked by a plain
/// select of the claims, which no shape, level or mount takes part in:
/// a derivation of the card's rows independent of its subscription.
async fn asked_items(notebook: &mut Notebook) -> Result<Vec<(String, String)>> {
    // `[todo:1 "Milk"]`: a todo and its value.
    let value = |row: &str| -> Option<(String, String)> {
        let (entity, value) = row.strip_prefix('[')?.strip_suffix(']')?.split_once(' ')?;
        Some((entity.to_string(), value.to_string()))
    };
    let (titles, _) = notebook
        .submit("(select [?t ?title] (?t :todo/title ?title) (?t :todo/list list:home))")
        .await?;
    let (states, _) = notebook
        .submit("(select [?t ?s] (?t :todo/state ?s) (?t :todo/list list:home))")
        .await?;
    let states: std::collections::BTreeMap<String, String> =
        states.iter().filter_map(|row| value(row)).collect();
    let mut items: Vec<(String, String)> = titles
        .iter()
        .filter_map(|row| value(row))
        .map(|(entity, title)| {
            let state = states
                .get(&entity)
                .map(|state| state.trim_start_matches(':').trim_end_matches(':'))
                .unwrap_or_default()
                .to_string();
            (state, title.trim_matches('"').to_string())
        })
        .collect();
    items.sort();
    Ok(items)
}

/// The to-do card through every change: each change the edit of the one
/// row it is behind, and the page given one operation of its kind. Where
/// `asked`, after each change the to-dos the card shows are the to-dos
/// a plain select of the claims answers ([`asked_items`]).
async fn the_card_through_its_changes() -> Result<(Vec<Stepped>, Vec<Evaluated>)> {
    the_card_asked(false).await
}

async fn the_card_asked(asked: bool) -> Result<(Vec<Stepped>, Vec<Evaluated>)> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CONCEPTS).await?;
    write(&mut notebook, r#"(assert (list:home :list/name "Home"))"#).await?;
    let mut card = Page::new(
        &notebook,
        &[CONCEPTS, CARD],
        "(select (list:home :list/card {:html ?card}))",
    )?;
    let mut log = Vec::new();

    let first = card.step(&notebook).await?;
    assert_eq!(first.edits, ["insert list:home"]);
    assert_eq!(card.html(), "<article><h2>Home</h2><ul></ul></article>");
    if asked {
        let mut shown = shown_items(&card.html());
        shown.sort();
        assert_eq!(
            shown,
            asked_items(&mut notebook).await?,
            "the card shows what is asked"
        );
    }
    log.push(first);

    write(
        &mut notebook,
        r#"(assert (todo:1 :todo/list list:home :todo/title "Buy milk" :todo/state :open))"#,
    )
    .await?;
    let added = card.step(&notebook).await?;
    // A label's value is the entity of its name: `:open` is `open:`.
    assert_eq!(added.edits, ["insert list:home/todo:1"]);
    assert_eq!(
        card.html(),
        r#"<article><h2>Home</h2><ul><li class="open" id="todo:1">Buy milk</li></ul></article>"#
    );
    if asked {
        let mut shown = shown_items(&card.html());
        shown.sort();
        assert_eq!(
            shown,
            asked_items(&mut notebook).await?,
            "the card shows what is asked"
        );
    }
    log.push(added);

    write(&mut notebook, r#"(assert (list:home :list/name "Chores"))"#).await?;
    let renamed = card.step(&notebook).await?;
    assert_eq!(renamed.edits, ["set list:home"]);
    assert_eq!(renamed.ops, [r#"text "Chores""#]);
    if asked {
        let mut shown = shown_items(&card.html());
        shown.sort();
        assert_eq!(
            shown,
            asked_items(&mut notebook).await?,
            "the card shows what is asked"
        );
    }
    log.push(renamed);

    write(
        &mut notebook,
        r#"(assert (todo:1 :todo/list list:home :todo/title "Buy oat milk" :todo/state :open))"#,
    )
    .await?;
    let retitled = card.step(&notebook).await?;
    assert_eq!(retitled.edits, ["set list:home/todo:1"]);
    assert_eq!(retitled.ops, [r#"text "Buy oat milk""#]);
    if asked {
        let mut shown = shown_items(&card.html());
        shown.sort();
        assert_eq!(
            shown,
            asked_items(&mut notebook).await?,
            "the card shows what is asked"
        );
    }
    log.push(retitled);

    write(
        &mut notebook,
        r#"(assert (todo:1 :todo/list list:home :todo/title "Buy oat milk" :todo/state :done))"#,
    )
    .await?;
    let completed = card.step(&notebook).await?;
    assert_eq!(completed.edits, ["set list:home/todo:1"]);
    assert_eq!(completed.ops, ["attributes li class=done id=todo:1"]);
    if asked {
        let mut shown = shown_items(&card.html());
        shown.sort();
        assert_eq!(
            shown,
            asked_items(&mut notebook).await?,
            "the card shows what is asked"
        );
    }
    log.push(completed);

    write(
        &mut notebook,
        r#"(assert (todo:2 :todo/list list:home :todo/title "Call mum" :todo/state :open))"#,
    )
    .await?;
    let second = card.step(&notebook).await?;
    assert_eq!(second.edits, ["insert list:home/todo:2"]);
    assert_eq!(
        card.html(),
        r#"<article><h2>Chores</h2><ul><li class="done" id="todo:1">Buy oat milk</li><li class="open" id="todo:2">Call mum</li></ul></article>"#,
        "the second after the first"
    );
    if asked {
        let mut shown = shown_items(&card.html());
        shown.sort();
        assert_eq!(
            shown,
            asked_items(&mut notebook).await?,
            "the card shows what is asked"
        );
    }
    log.push(second);

    write(
        &mut notebook,
        r#"(retract (todo:2 :todo/list list:home :todo/title "Call mum" :todo/state :open))"#,
    )
    .await?;
    let removed = card.step(&notebook).await?;
    assert_eq!(removed.edits, ["remove list:home/todo:2"]);
    if asked {
        let mut shown = shown_items(&card.html());
        shown.sort();
        assert_eq!(
            shown,
            asked_items(&mut notebook).await?,
            "the card shows what is asked"
        );
    }
    log.push(removed);

    write(
        &mut notebook,
        r#"(retract (todo:1 :todo/list list:home :todo/title "Buy oat milk" :todo/state :done))"#,
    )
    .await?;
    let emptied = card.step(&notebook).await?;
    assert_eq!(emptied.edits, ["remove list:home/todo:1"]);
    if asked {
        let mut shown = shown_items(&card.html());
        shown.sort();
        assert_eq!(
            shown,
            asked_items(&mut notebook).await?,
            "the card shows what is asked"
        );
    }
    log.push(emptied);
    assert_eq!(
        card.html(),
        "<article><h2>Chores</h2><ul></ul></article>",
        "the card stays, its heading and its list"
    );

    // A write that touches no level gives no edit.
    write(&mut notebook, r#"(assert (list:work :list/name "Work"))"#).await?;
    assert_eq!(card.step(&notebook).await?, Stepped::default());
    Ok((log, card.evaluated))
}

/// Each chain a level subscription: adding a to-do is one insert,
/// renaming the list one text, retitling a to-do one text, completing it
/// one attribute, removing it one remove, and emptying the list keeps the
/// card. After every step the page held is the page drawn afresh.
#[dialog_common::test]
async fn it_maintains_the_card_from_subscriptions() -> Result<()> {
    let (log, _) = the_card_through_its_changes().await?;
    let kinds: Vec<Vec<&str>> = log.iter().map(kind).collect();
    // The card inserted; a to-do added; the list renamed; a to-do
    // retitled; one completed; another added; each removed. One edit a
    // step, each checked whole, and the page against a fresh drawing, in
    // the steps themselves.
    assert_eq!(
        kinds,
        [
            ["insert"],
            ["insert"],
            ["text"],
            ["text"],
            ["attribute"],
            ["insert"],
            ["remove"],
            ["remove"],
        ]
    );
    Ok(())
}

/// The page of a list whose rows are `row`, over [`CONCEPTS`].
fn rows_of(row: &str) -> String {
    format!(
        "(concept :todo/check :the app.todo/check :as {{:item entity}})
        (concept :list/rows :the app.list/rows :as {{:html any}})
        (view/html (?l :list/rows [:ul ... (distinct {row})])
          (?l :list/name _) (?t :todo/list ?l) (?t :todo/title ?title))"
    )
}

/// What a list of `row` draws first, and the operations each of the writes
/// gives a page that is open.
async fn drawn_through(row: &str) -> Result<(String, Vec<Vec<String>>)> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CONCEPTS).await?;
    write(
        &mut notebook,
        r#"(assert (list:home :list/name "Home"))
           (assert (todo:1 :todo/list list:home :todo/title "Milk"))
           (assert (todo:2 :todo/list list:home :todo/title "Milk"))"#,
    )
    .await?;
    let mut page = Page::new(
        &notebook,
        &[CONCEPTS, &rows_of(row)],
        "(select (list:home :list/rows {:html ?h}))",
    )?;
    page.step(&notebook).await?;
    let first = page.html();
    let mut given = Vec::new();
    for change in [
        r#"(assert (todo:2 :todo/title "Oats"))"#,
        r#"(assert (todo:2 :todo/title "Milk"))"#,
        "(retract (todo:1 :todo/list list:home))",
        "(retract (todo:2 :todo/list list:home))",
    ] {
        write(&mut notebook, change).await?;
        given.push(page.step(&notebook).await?.edits);
    }
    assert_eq!(page.html(), "<ul></ul>");
    Ok((first, given))
}

/// Two to-dos of one title are one row of a list that shows the title alone.
/// One of them called something else gives a row and takes none, and the row
/// they share goes with the last.
#[dialog_common::test]
async fn it_draws_two_things_that_show_the_same_once() -> Result<()> {
    let (first, given) = drawn_through("[:li ?title]").await?;
    assert_eq!(first, "<ul><li>Milk</li></ul>");
    assert_eq!(
        given,
        [
            vec!["insert list:home/Oats"],
            vec!["remove list:home/Oats"],
            vec![],
            vec!["remove list:home/Milk"],
        ]
    );
    Ok(())
}

/// A row that sends its to-do is one of the to-do: two of one title are both
/// drawn, and one that is called something else stays the element it is, so
/// that who types in it goes on typing.
#[dialog_common::test]
async fn it_keeps_the_element_of_a_row_that_sends_its_item() -> Result<()> {
    let row = "[:li ?title [:button {:onclick (:todo/check! {:item ?t})} \"Done\"]]";
    let (first, given) = drawn_through(row).await?;
    assert_eq!(first.matches("<li>Milk").count(), 2, "{first}");
    assert_eq!(
        given,
        [
            ["set list:home/todo:2"],
            ["set list:home/todo:2"],
            ["remove list:home/todo:1"],
            ["remove list:home/todo:2"],
        ]
    );
    Ok(())
}

/// A card that another view draws, with a list in it, is one of what it is
/// drawn for: two lists of one name are two cards, each with its own to-dos
/// and never with the other's, also where the page of them is drawn in
/// another. A list written in the row itself is one of what the row shows, and
/// has the to-dos of both.
#[dialog_common::test]
async fn it_draws_a_placed_card_with_a_list_for_each_thing() -> Result<()> {
    const CARDS: &str = r#"
        (concept :list/items :the app.list/items :as {:html any})
        (concept :page/lists :the app.page/lists :as {:html any})
        (concept :page/whole :the app.page/whole :as {:html any})
        (concept :page/merged :the app.page/merged :as {:html any})
        (view/html (?l :list/items [:p ?n ... (distinct [:b ?title])])
          (?l :list/name ?n) (?t :todo/list ?l) (?t :todo/title ?title))
        (view/html (page:1 :page/lists [:div ... (distinct ?card)])
          (?l :list/items {:html ?card}))
        (view/html (page:1 :page/whole [:main ?lists]) (page:1 :page/lists {:html ?lists}))
        (view/html (page:1 :page/merged [:div ... (distinct [:p ?n ... (distinct [:b ?title])])])
          (?l :list/name ?n) (?t :todo/list ?l) (?t :todo/title ?title))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CONCEPTS).await?;
    write(
        &mut notebook,
        r#"(assert (list:1 :list/name "Corner"))
           (assert (list:2 :list/name "Corner"))
           (assert (todo:1 :todo/list list:1 :todo/title "Milk"))
           (assert (todo:2 :todo/list list:2 :todo/title "Air"))"#,
    )
    .await?;
    let mut pages = Vec::new();
    for page in ["lists", "whole", "merged"] {
        let select = format!("(select (page:1 :page/{page} {{:html ?h}}))");
        pages.push(Page::new(&notebook, &[CONCEPTS, CARDS], &select)?);
    }
    for (change, cards, merged) in [
        (
            "",
            "<p>Corner<b>Milk</b></p><p>Corner<b>Air</b></p>",
            "<p>Corner<b>Air</b><b>Milk</b></p>",
        ),
        (
            r#"(assert (todo:3 :todo/list list:2 :todo/title "Zinc"))"#,
            "<p>Corner<b>Milk</b></p><p>Corner<b>Air</b><b>Zinc</b></p>",
            "<p>Corner<b>Air</b><b>Milk</b><b>Zinc</b></p>",
        ),
        (
            "(retract (todo:1 :todo/list list:1))",
            "<p>Corner</p><p>Corner<b>Air</b><b>Zinc</b></p>",
            "<p>Corner<b>Air</b><b>Zinc</b></p>",
        ),
        // Alike to the last to-do, and drawn twice: a limit, #2332.
        (
            "(retract (todo:2 :todo/list list:2)) (retract (todo:3 :todo/list list:2))",
            "<p>Corner</p><p>Corner</p>",
            "<p>Corner</p>",
        ),
    ] {
        write(&mut notebook, change).await?;
        for page in &mut pages {
            page.step(&notebook).await?;
        }
        let drawn: Vec<String> = pages.iter().map(Page::html).collect();
        let expected = [
            format!("<div>{cards}</div>"),
            format!("<main><div>{cards}</div></main>"),
            format!("<div>{merged}</div>"),
        ];
        assert_eq!(drawn, expected, "{change}");
    }
    Ok(())
}

/// The card kept by its subscription shows, after every change (adds,
/// a rename, a retitle, a completion and retracts), the to-dos a plain
/// select of the claims answers then: a derivation through no shape,
/// level or mount. Every step also checks the rows folded from its edits
/// against the select of the view answered afresh (`Page::step`).
#[dialog_common::test]
async fn it_maintains_the_card_by_asking_again_alike() -> Result<()> {
    let (log, _) = the_card_asked(true).await?;
    assert!(!log.is_empty(), "the changes give edits to compare");
    let (subscribed, _) = the_card_through_its_changes().await?;
    assert_eq!(log, subscribed, "asking changes no edit");
    Ok(())
}

/// Each level of the card is evaluated whole at its first poll, and the
/// items' level once more when the list is renamed: each item is derived
/// through the list's name, so the change touches every one of them, and
/// one evaluation answers it. Every other change is kept from the change.
#[dialog_common::test]
async fn it_evaluates_each_level_of_the_card_whole_once() -> Result<()> {
    let (_, evaluated) = the_card_through_its_changes().await?;
    // A level's count is of the whole evaluations of its queries and of
    // every level below it (`LevelCounts::recomputes`): the items' level
    // groups its rows by the query that gives them, evaluated once, and
    // the card's root its own groups once over the items' one. The list's
    // root is asked of a constant subject, `list:home`, and a change of
    // its name, a claim of one value replaced, is kept from the change
    // like any other. The third step is the rename.
    for (step, now) in evaluated.iter().enumerate() {
        let expected = if step < 2 { [2, 1] } else { [3, 2] };
        assert_eq!(now, &[expected], "after step {step}");
    }
    Ok(())
}

/// Tasks with a title, and tags of many values, and the claims a view reads them by.
const TASKS: &str = r#"
    (concept :task/title :the xyz.task/title :as text)
    (concept :task/tag :the xyz.task/tag :as text)"#;

/// The row takes all its tags, a chip each, in a repeat: none is no
/// chip, and the row stays.
const TAGGED: &str = r#"
    (concept :task/row :the app.task/row :as {:html any})
    (view/html (?t :task/row ?row)
      (?t :task/title ?title)
      (?t :task/tag* ?g)
      (?row = [:li ?title ... (distinct [:span {:class "tag"} ?g])]))"#;

/// A row for each tag, the tag shown outside a repeat.
const FLAT: &str = r#"
    (concept :task/flat :the app.task/flat :as {:html any})
    (view/html (?t :task/flat ?row)
      (?t :task/title ?title)
      (?t :task/tag* ?g)
      (?row = [:li ?title [:span {:class "tag"} ?g]]))"#;

/// The to-do row with its chips repeated: "Buy milk" with two, "Call
/// mum" with its `li` and none. A tag added to "Call mum" is one insert
/// of a `span`; a to-do renamed is one text; a tag removed is one remove.
/// A tag shown outside a repeat, one row of each tag, is refused where
/// it is defined, naming the repeat that shows each.
#[dialog_common::test]
async fn it_maintains_a_row_whose_chips_are_collected() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, TASKS).await?;
    write(
        &mut notebook,
        r#"(assert (task:1 :task/title "Buy milk"))
           (assert (task:1 :task/tag* "errand"))
           (assert (task:1 :task/tag* "home"))
           (assert (task:2 :task/title "Call mum"))"#,
    )
    .await?;
    let mut rows = Page::new(
        &notebook,
        &[TASKS, TAGGED],
        "(select (?t :task/row {:html ?row}))",
    )?;
    rows.step(&notebook).await?;
    assert_eq!(
        rows.html(),
        r#"<li>Buy milk<span class="tag">errand</span><span class="tag">home</span></li><li>Call mum</li>"#
    );

    write(&mut notebook, r#"(assert (task:2 :task/tag* "phone"))"#).await?;
    let tagged = rows.step(&notebook).await?;
    assert_eq!(tagged.edits, ["insert task:2/phone"]);
    assert_eq!(kind(&tagged), ["insert"]);
    write(
        &mut notebook,
        r#"(assert (task:1 :task/title "Buy oat milk"))"#,
    )
    .await?;
    let renamed = rows.step(&notebook).await?;
    assert_eq!(renamed.edits, ["set task:1"]);
    assert_eq!(renamed.ops, [r#"text "Buy oat milk""#]);
    write(&mut notebook, r#"(retract (task:1 :task/tag* "home"))"#).await?;
    let untagged = rows.step(&notebook).await?;
    assert_eq!(untagged.edits, ["remove task:1/home"]);
    assert_eq!(kind(&untagged), ["remove"]);

    // The tag outside a repeat: refused, naming the repeat markup takes,
    // an element a row.
    let refused = refusal(&[TASKS], FLAT);
    assert!(
        matches!(&refused, Error::Shape(ShapeError::Undetermined(hole)) if hole == "g")
            && refused
                .to_string()
                .contains("[:ul ... (distinct [:li ?g])]"),
        "{refused:?}"
    );
    Ok(())
}

/// The rows with their chips repeated, kept through an item added, a
/// member added to its repeat, a member removed, the last member removed
/// and the item removed: each step the edit of the one row it is behind.
/// The last chip removed leaves the row, with no chip; the row removed is
/// one remove.
#[dialog_common::test]
async fn it_drives_a_view_with_a_collected_part_as_the_layers_do() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, TASKS).await?;
    write(
        &mut notebook,
        r#"(assert (task:1 :task/title "Buy milk"))
           (assert (task:1 :task/tag* "errand"))"#,
    )
    .await?;
    let mut page = Page::new(
        &notebook,
        &[TASKS, TAGGED],
        "(select (?t :task/row {:html ?row}))",
    )?;
    assert_eq!(
        page.step(&notebook).await?.edits,
        ["insert task:1", "insert task:1/errand"]
    );
    // Each insert where it was at d778d09bb: the new task after task:1,
    // and each chip first, `garden` before `home`.
    let steps: Vec<(&str, &str, &[&str])> = vec![
        (
            r#"(assert (task:3 :task/title "Water plants"))"#,
            "insert task:3",
            &["after task:1"],
        ),
        (
            r#"(assert (task:3 :task/tag* "home"))"#,
            "insert task:3/home",
            &["first"],
        ),
        (
            r#"(assert (task:3 :task/tag* "garden"))"#,
            "insert task:3/garden",
            &["first"],
        ),
        (
            r#"(retract (task:3 :task/tag* "garden"))"#,
            "remove task:3/garden",
            &[],
        ),
        (
            r#"(retract (task:3 :task/tag* "home"))"#,
            "remove task:3/home",
            &[],
        ),
        (
            r#"(retract (task:3 :task/title "Water plants"))"#,
            "remove task:3",
            &[],
        ),
    ];
    let mut emptied = false;
    for (change, expected, at) in steps {
        write(&mut notebook, change).await?;
        let stepped = page.step(&notebook).await?;
        assert_eq!(stepped.edits, [expected], "after {change}");
        assert_eq!(stepped.placed, at, "where, after {change}");
        if change.contains(r#":task/tag* "home""#) && change.starts_with("(retract") {
            emptied = true;
            assert_eq!(
                page.html(),
                r#"<li>Buy milk<span class="tag">errand</span></li><li>Water plants</li>"#,
                "the last chip removed leaves the row, with none"
            );
        }
    }
    // The last chip's removal is among the steps, so the check above ran.
    assert!(emptied, "no step removed the last chip");
    assert_eq!(
        page.html(),
        r#"<li>Buy milk<span class="tag">errand</span></li>"#
    );
    Ok(())
}

/// A board of lists, its lists each a card of lines, each line with its
/// chips: a view nested two levels below its root.
const BOARD: &str = r#"
    (concept :task/list :the xyz.task/list :as entity)
    (concept :task/title :the xyz.task/title :as text)
    (concept :task/tag :the xyz.task/tag :as text)
    (concept :shelf/name :the xyz.shelf/name :as text)"#;

const BOARD_VIEWS: &str = r#"
    (concept :task/line :the app.task/line :as {:html any})
    (view/html (?t :task/line ?line)
      (?t :task/title ?title)
      (?t :task/tag* ?g)
      (?line = [:li {:id ?t} ?title ... (distinct [:span {:class "tag"} ?g])]))
    (concept :shelf/card :the app.shelf/card :as {:html any})
    (view/html (?l :shelf/card ?card)
      (?l :shelf/name ?name)
      (?t :task/list ?l)
      (?t :task/line {:html ?line})
      (?card = [:section [:h2 ?name] [:ul ... (distinct ?line)]]))"#;

/// A view two levels deep is kept by edits at every level: a chip added
/// to a line of a card is one insert under that line, a line renamed is
/// one set, a line added is one insert under its card, and a chip removed
/// is one remove. Every step's page is the page drawn afresh.
#[dialog_common::test]
async fn it_maintains_a_view_nested_two_levels_deep() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, BOARD).await?;
    write(
        &mut notebook,
        r#"(assert (list:home :shelf/name "Home"))
           (assert (task:1 :task/list list:home :task/title "Buy milk"))
           (assert (task:1 :task/tag* "errand"))"#,
    )
    .await?;
    let mut card = Page::new(
        &notebook,
        &[BOARD, BOARD_VIEWS],
        "(select (?l :shelf/card {:html ?card}))",
    )?;
    card.step(&notebook).await?;
    assert_eq!(
        card.html(),
        r#"<section><h2>Home</h2><ul><li id="task:1">Buy milk<span class="tag">errand</span></li></ul></section>"#
    );
    // Each insert where it was at d778d09bb: `shop` after `errand`, and
    // task:2 after task:1.
    let steps: Vec<(&str, &str, &[&str])> = vec![
        (
            r#"(assert (task:1 :task/tag* "shop"))"#,
            "insert list:home/task:1/shop",
            &["after errand"],
        ),
        (
            r#"(assert (task:1 :task/list list:home :task/title "Buy oat milk"))"#,
            "set list:home/task:1",
            &[],
        ),
        (
            r#"(assert (task:2 :task/list list:home :task/title "Call mum"))"#,
            "insert list:home/task:2",
            &["after task:1"],
        ),
        (
            r#"(retract (task:1 :task/tag* "errand"))"#,
            "remove list:home/task:1/errand",
            &[],
        ),
    ];
    for (change, expected, at) in steps {
        write(&mut notebook, change).await?;
        let stepped = card.step(&notebook).await?;
        assert_eq!(stepped.edits, [expected], "after {change}");
        assert_eq!(stepped.placed, at, "where, after {change}");
    }
    assert_eq!(
        card.html(),
        r#"<section><h2>Home</h2><ul><li id="task:1">Buy oat milk<span class="tag">shop</span></li><li id="task:2">Call mum</li></ul></section>"#
    );
    Ok(())
}

/// The list card with a count of what is open, and an item a to-do.
const SUMMARY: &str = r#"
    (concept :list/summary :the app.list/summary :as {:html any})
    (view/html (?l :list/summary ?card)
      (?l :list/name ?name)
      (?t :todo/list ?l :todo/state :open)
      (?card = [:article
                 [:h2 ?name]
                 [:p (count ?t) " open"]]))"#;

/// A view that shows a count beside what it reads: the count is a
/// number of the card's row, `0` for a list with nothing open and `1`
/// once a to-do is open (`design/views/differential-subscriptions.md`,
/// §3.6). Until 2026-12-13 it was refused where it was defined, naming a
/// count in a query of its own; `query` is gone and a view or a concept
/// counts in its own value.
#[dialog_common::test]
async fn it_shows_a_count_in_a_view() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CONCEPTS).await?;
    write(
        &mut notebook,
        &format!("{SUMMARY}\n(assert (list:home :list/name \"Home\"))"),
    )
    .await?;
    let (answers, _) = notebook
        .submit("(select (list:home :list/summary {:html ?card}))")
        .await?;
    assert_eq!(
        answers,
        [r#"(list:home :list/summary {:html [:article [:h2 "Home"] [:p 0 " open"]]})"#]
    );
    write(
        &mut notebook,
        r#"(assert (todo:1 :todo/list list:home :todo/title "Buy milk" :todo/state :open))"#,
    )
    .await?;
    let (answers, _) = notebook
        .submit("(select (list:home :list/summary {:html ?card}))")
        .await?;
    assert_eq!(
        answers,
        [r#"(list:home :list/summary {:html [:article [:h2 "Home"] [:p 1 " open"]]})"#]
    );
    Ok(())
}

/// What a query of its own counted, a concept counts in a field: `0` for
/// a list with nothing open and `1` once a to-do is open. Ported from
/// `it_counts_in_a_query_of_its_own` when `query` went (2026-12-13).
#[dialog_common::test]
async fn it_counts_in_a_concepts_field() -> Result<()> {
    const OPEN: &str = r#"
        (concept :list/open :the app.list/open :as {:n any})
        (rule (deduce (?l :list/open {:n (count ?open)}))
          (?l :list/name _)
          (?open :todo/list ?l :todo/state :open))"#;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CONCEPTS).await?;
    write(
        &mut notebook,
        &format!("{OPEN}\n(assert (list:home :list/name \"Home\"))"),
    )
    .await?;
    let (answers, _) = notebook
        .submit("(select (list:home :list/open {:n ?n}))")
        .await?;
    assert_eq!(answers, ["(list:home :list/open {:n 0})"]);
    write(
        &mut notebook,
        r#"(assert (todo:1 :todo/list list:home :todo/title "Buy milk" :todo/state :open))"#,
    )
    .await?;
    let (answers, _) = notebook
        .submit("(select (list:home :list/open {:n ?n}))")
        .await?;
    assert_eq!(answers, ["(list:home :list/open {:n 1})"]);
    Ok(())
}

const CORE: &str = include_str!("fixtures/core.clj");
const NOTEBOOK: &str = include_str!("fixtures/notebook.clj");
const NOTEBOOK_VIEWS: &str = include_str!("fixtures/notebook-views.clj");
const TABLE: &str = include_str!("fixtures/table.clj");
const TABLE_VIEWS: &str = include_str!("fixtures/table-views.clj");

/// A branch with core, a sketch's definitions and its views on it.
async fn sketched(sketch: &str, views: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CORE).await?;
    write(&mut notebook, &forms_of(sketch, false)?).await?;
    write(&mut notebook, views).await?;
    Ok(notebook)
}

/// The notebook's page: whole for a notebook with no block. A block
/// placed before the first is one insert of its entry, and the order
/// follows the positions.
#[dialog_common::test]
async fn it_maintains_the_notebook_page_by_position() -> Result<()> {
    let mut notebook = sketched(NOTEBOOK, NOTEBOOK_VIEWS).await?;
    write(
        &mut notebook,
        r#"(assert (notebook:1 :notebook/title "Plan"))"#,
    )
    .await?;
    let sketch = forms_of(NOTEBOOK, false)?;
    let mut page = Page::new(
        &notebook,
        &[CORE, &sketch, NOTEBOOK_VIEWS],
        "(select (notebook:1 :notebook/ui {:html ?ui}))",
    )?;
    page.step(&notebook).await?;
    let empty = r#"<notebook-save style="display: block;"><tonk-notebook data-subject="notebook:1" data-notebook="notebook:1" title="Plan" style="display: block;"><div class="notebook-data" hidden=""><div class="notebook-order"></div><div class="notebook-block-rows"></div></div></tonk-notebook></notebook-save>"#;
    assert_eq!(page.html(), empty, "the whole page, with no block");

    write(
        &mut notebook,
        r#"(assert (notebook:1 :notebook/at* {"N5" block:b}))
           (assert (block:b :block/notebook notebook:1 :block/source "Second"))"#,
    )
    .await?;
    page.step(&notebook).await?;
    write(
        &mut notebook,
        r#"(assert (notebook:1 :notebook/at* {"N1" block:a}))"#,
    )
    .await?;
    let placed = page.step(&notebook).await?;
    assert_eq!(placed.edits, ["insert notebook:1/block:a,N1"]);
    assert!(
        page.html().contains(
            r#"<div class="notebook-order"><span class="notebook-order__item" data-block="block:a" data-key="N1"></span><span class="notebook-order__item" data-block="block:b" data-key="N5"></span></div>"#
        ),
        "{}",
        page.html()
    );
    Ok(())
}

/// An index, a view of no entity that only repeats: one container with
/// nothing in it when there is nothing, and a notebook added is one
/// insert inside it, not a second container.
#[dialog_common::test]
async fn it_maintains_an_index_as_one_container() -> Result<()> {
    let mut notebook = sketched(NOTEBOOK, NOTEBOOK_VIEWS).await?;
    let sketch = forms_of(NOTEBOOK, false)?;
    let mut index = Page::new(
        &notebook,
        &[CORE, &sketch, NOTEBOOK_VIEWS],
        "(select (?d :notebook/directory {:html ?directory}))",
    )?;
    index.step(&notebook).await?;
    assert_eq!(index.html(), r#"<div class="notebook-index"></div>"#);
    write(
        &mut notebook,
        r#"(assert (notebook:1 :notebook/title "Plan"))"#,
    )
    .await?;
    let added = index.step(&notebook).await?;
    assert_eq!(added.edits.len(), 1, "{added:?}");
    assert!(added.edits[0].starts_with("insert "), "{added:?}");
    assert!(added.edits[0].ends_with("/notebook:1"), "{added:?}");
    assert_eq!(
        index.html(),
        r#"<div class="notebook-index"><a class="notebook-index__item" href="/notebook/notebook%3A1"><span class="notebook-index__title">Plan</span></a></div>"#
    );
    Ok(())
}

/// The tag of a part's row, where it is an element.
fn tag(shape: &Shape) -> String {
    match shape {
        Shape::Tuple(items) => match items.first() {
            Some(Shape::Literal(Syntax::Reference(tag))) => tag.clone(),
            Some(Shape::Literal(other)) => other.to_string(),
            _ => "?".into(),
        },
        Shape::Hole(hole) => format!("?{hole}"),
        Shape::Record(entries) => entries
            .iter()
            .map(|(_, shape)| tag(shape))
            .collect::<Vec<_>>()
            .join(" "),
        _ => "?".into(),
    }
}

/// Every view of the sketches, laid out: each part of its shape, and
/// what tells its rows apart.
#[dialog_common::test]
async fn it_lays_out_every_view_of_the_sketches() -> Result<()> {
    let notebook_sketch = forms_of(NOTEBOOK, true)?;
    let table_sketch = forms_of(TABLE, true)?;
    let mut said = Vec::new();
    for (documents, asked) in [
        (
            [CORE, notebook_sketch.as_str(), NOTEBOOK_VIEWS],
            "(select (?n :notebook/ui {:html ?ui}))",
        ),
        (
            [CORE, notebook_sketch.as_str(), NOTEBOOK_VIEWS],
            "(select (?d :notebook/directory {:html ?d}))",
        ),
        (
            [CORE, notebook_sketch.as_str(), NOTEBOOK_VIEWS],
            "(select (?site :notebook/index-page {:html ?page}))",
        ),
        (
            [CORE, notebook_sketch.as_str(), NOTEBOOK_VIEWS],
            "(select (?site :notebook/page {:html ?page}))",
        ),
        (
            [CORE, table_sketch.as_str(), TABLE_VIEWS],
            "(select (?t :table/ui {:html ?ui}))",
        ),
        (
            [CORE, table_sketch.as_str(), TABLE_VIEWS],
            "(select (?d :table/directory {:html ?d}))",
        ),
    ] {
        let subscription = subscription_of(&documents, asked)?;
        let parts: Vec<String> = subscription
            .shaped
            .parts
            .iter()
            .map(|part| {
                let order = match part.order.is_empty() {
                    true => String::new(),
                    false => format!(" in [{}]", part.order.join(" ")),
                };
                format!("{} by [{}]{order}", tag(&part.row), part.identity.join(" "))
            })
            .collect();
        said.push(format!(
            "{}: {}",
            subscription.shaped.name,
            parts.join(", ")
        ));
    }
    assert_eq!(
        said,
        [
            "xyz.example.notebook.view/ui: :notebook-save by [n], :span by [b[call1] \
             k[call1]] in [k[call1]], :div by [r]",
            "xyz.example.notebook.view/directory: :div by [], :a by [n]",
            "xyz.example.notebook.view/index-page: :tonk-notebook-index by [site], :a by \
             [n[call1]]",
            "xyz.example.notebook.view/page: :div by [site], :span by [b[call1] k[call1]] in \
             [k[call1]], :div by [r]",
            "xyz.tonk.table.view/ui: :tonk-table by [t], :div by [s], :div by [c], :div by [k], \
             :div by [r]",
            "xyz.tonk.table.view/directory: :div by [], :tonk-table by [t], :div by [s[call1]], \
             :div by [c[call1]], :div by [k[call1]], :div by [r[call1]]",
        ]
    );
    Ok(())
}

/// The table's page and directory, restated: with no table the
/// directory stands empty; with the sketch's seeds it holds the one
/// workbook's page, and that page holds its sheet and its cells; no
/// column or row is sized, so their sets stand empty.
#[dialog_common::test]
async fn it_renders_the_tables_page_and_directory() -> Result<()> {
    let mut notebook = sketched(TABLE, TABLE_VIEWS).await?;
    let sketch = forms_of(TABLE, false)?;
    let mut all = Page::new(
        &notebook,
        &[CORE, &sketch, TABLE_VIEWS],
        "(select (?d :table/directory {:html ?d}))",
    )?;
    all.step(&notebook).await?;
    assert_eq!(all.html(), r#"<div class="table-directory"></div>"#);
    write(&mut notebook, &written(TABLE)?).await?;
    all.step(&notebook).await?;
    let mut one = Page::new(
        &notebook,
        &[CORE, &sketch, TABLE_VIEWS],
        "(select (id:table/book :table/ui {:html ?ui}))",
    )?;
    one.step(&notebook).await?;
    let written = one.html();
    assert!(
        written.starts_with(r#"<tonk-table subject="id:table/book">"#),
        "{written}"
    );
    for (rows, count) in [
        ("table-sheet-row", 1),
        ("table-cell-row", 14),
        ("table-column-row", 0),
        ("table-rowsize-row", 0),
    ] {
        assert_eq!(
            written.matches(&format!("class=\"{rows}\"")).count(),
            count,
            "{rows}: {written}"
        );
    }
    assert_eq!(
        all.html(),
        format!(r#"<div class="table-directory">{written}</div>"#)
    );
    Ok(())
}

/// A handler of the table's page posts what table.clj reads: the sheet
/// row's `renamesheet`, fired with the new name in its `detail`, builds
/// `(:table/rename-sheet! …)` with the row's sheet, the entity a premise
/// of the view reads, and the command, sent as the page built it,
/// renames the sheet, whose row on the page shows the new name. (A page
/// reads no entity: a handler reading the sheet off `.detail` is refused
/// at check, `Error::EventType`, `view_shapes.rs`
/// `an_event_read_its_field_cannot_hold_is_refused`.)
#[dialog_common::test]
async fn it_renames_a_sheet_through_the_tables_page() -> Result<()> {
    let mut notebook = sketched(TABLE, TABLE_VIEWS).await?;
    let sketch = forms_of(TABLE, false)?;
    write(&mut notebook, &written(TABLE)?).await?;
    let mut one = Page::new(
        &notebook,
        &[CORE, &sketch, TABLE_VIEWS],
        "(select (id:table/book :table/ui {:html ?ui}))",
    )?;
    let first = one.step(&notebook).await?;
    assert!(
        one.html().contains(r#"data-name="Sheet1""#),
        "{}",
        one.html()
    );
    let rename = first
        .bound
        .iter()
        .find(|binding| binding.kind == "renamesheet")
        .ok_or_else(|| anyhow::anyhow!("renamesheet bound: {:?}", first.bound))?;
    let data = rename
        .reads
        .iter()
        .map(|read| match read {
            dialog_html::Read::Detail(path) if path == &["name"] => {
                Ok(dialog_html::Datum::Text("Totals".into()))
            }
            other => Err(anyhow::anyhow!("an unexpected read {other:?}")),
        })
        .collect::<Result<Vec<_>>>()?;
    let command = one.html.fired(&dialog_html::Fired {
        binding: rename.binding,
        data,
        command: None,
    })?;
    assert_eq!(
        command.text()?,
        r#"(:table/rename-sheet! {:name "Totals" :sheet id:table/book/sheet1})"#
    );
    write(&mut notebook, &command.text()?).await?;
    let renamed = one.step(&notebook).await?;
    assert_eq!(renamed.edits.len(), 1, "{renamed:?}");
    assert!(
        one.html().contains(r#"data-name="Totals""#),
        "{}",
        one.html()
    );
    assert!(
        !one.html().contains(r#"data-name="Sheet1""#),
        "{}",
        one.html()
    );
    Ok(())
}

/// An attribute written as a list is its parts joined, as text children
/// are: fixed text and a value of the row, one after the other.
#[dialog_common::test]
async fn it_joins_the_parts_of_an_attribute_written_as_a_list() -> Result<()> {
    let link = r##"
        (concept :list/link :the app.list/link :as {:html any})
        (view/html (?l :list/link ?link)
          (?l :list/name ?name)
          (?link = [:a {:href ["/lists/" ?name "#top"] :class "list"} ?name]))"##;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CONCEPTS).await?;
    write(&mut notebook, r#"(assert (list:home :list/name "home"))"#).await?;
    let mut shown = Page::new(
        &notebook,
        &[CONCEPTS, link],
        "(select (list:home :list/link {:html ?link}))",
    )?;
    shown.step(&notebook).await?;
    assert_eq!(
        shown.html(),
        r##"<a href="/lists/home#top" class="list">home</a>"##
    );
    Ok(())
}

/// A view whose markup places a view no document defines is refused
/// where it is defined, naming the relation: markup holds a view's
/// value. Until 2026-12-01 it was drawn as its source,
/// `[:view-source "(todo todo:1 …)"]`, a path of views alone
/// (`design/views/audit.md`, item 6).
#[dialog_common::test]
fn it_refuses_markup_that_collects_a_query_no_document_defines() {
    let board = r#"
        (concept :list/board :the app.list/board :as {:html any})
        (view/html (?l :list/board ?board)
          (?l :list/name ?name)
          (?t :todo/list ?l)
          (?t :todo/missing {:html ?item})
          (?board = [:article [:h2 ?name] ... (distinct ?item)]))"#;
    let refused = refusal(&[CONCEPTS], board);
    assert!(
        matches!(&refused, Error::Undeclared(said) if said == ":todo/missing"),
        "{refused:?}"
    );
}

/// A view asked with `select` is answered once by the session: its
/// value, the markup, and drawn once as HTML, the page.
#[dialog_common::test]
async fn it_renders_a_view_asked_once() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CONCEPTS).await?;
    write(&mut notebook, CARD).await?;
    write(
        &mut notebook,
        r#"(assert (list:home :list/name "Home"))
           (assert (todo:1 :todo/list list:home :todo/title "Buy milk" :todo/state :open))"#,
    )
    .await?;
    let (report, _) = notebook
        .submit("(select (list:home :list/card {:html ?card}))")
        .await?;
    assert_eq!(
        report,
        [
            r#"(list:home :list/card {:html [:article [:h2 "Home"] [:ul [:li {:class :open :id todo:1} "Buy milk"]]]})"#
        ]
    );
    let subscription = subscription_of(
        &[CONCEPTS, CARD],
        "(select (list:home :list/card {:html ?card}))",
    )?;
    let (places, frame) = Live::new(notebook.branch.clone())
        .once(&subscription, &dialog_html::policies(), &notebook.operator)
        .await?;
    assert_eq!(
        dialog_html::render(places, frame)?,
        r#"<article><h2>Home</h2><ul><li class="open" id="todo:1">Buy milk</li></ul></article>"#
    );
    Ok(())
}

/// Whether an error is the refusal a case of a view asks for.
type Refuses = fn(&Error) -> bool;

/// What a view may not say is refused where it is analyzed: the view
/// form as it was, retired, a variable no premise binds, an event of no
/// declared command or of other fields, and `false` as an attribute.
#[dialog_common::test]
async fn it_refuses_what_a_view_may_not_say() -> Result<()> {
    let command = r#"
        (concept :todo/toggle :the app.todo/toggle :as {:todo entity})
        (concept :list/x :the app.list/x :as {:html any})"#;
    let cases: [(&str, Refuses); 5] = [
        (
            "(view/html todo :row [:li ?title] (?t :todo/title ?title))",
            |error| {
                matches!(error, Error::Refused(why)
                if why.starts_with("todo is no head of a view") && why.contains("(?item :grocery/row [:li ?name])"))
            },
        ),
        (
            "(view/html (?l :list/x ?x) (?l :list/name ?name) (?x = [:h2 ?other]))",
            |error| matches!(error, Error::Shape(ShapeError::Unbound(name)) if name == "other"),
        ),
        (
            "(view/html (?l :list/x ?x) (?l :list/name ?name)
               (?x = [:h2 {:onclick (:todo/nothing! {:todo ?l})} ?name]))",
            |error| {
                matches!(error, Error::Refused(why)
                    if why.contains("todo/nothing!") && why.contains("no concept in the channel"))
            },
        ),
        (
            "(view/html (?l :list/x ?x) (?l :list/name ?name)
               (?x = [:h2 {:onclick (:todo/toggle! {:todo ?l :done true})} ?name]))",
            |error| {
                matches!(error, Error::Refused(why)
                    if why.contains("every field its command declares and no other")
                        && why.contains(":done"))
            },
        ),
        (
            "(view/html (?l :list/x ?x) (?l :list/name ?name)
               (?x = [:h2 {:title [\"is \" false]} ?name]))",
            |error| matches!(error, Error::Refused(why) if why.contains("false")),
        ),
    ];
    for (text, refused) in cases {
        let error = refusal(&[CONCEPTS, command], text);
        assert!(refused(&error), "{text}: {error:?}");
    }
    Ok(())
}

/// `view` is no word of the notation (`track-concept.md` C35): in a
/// template, `(view todo :item)` is said of nothing as `(frobnicate todo
/// :item)` is, and `{:view :row}` is an attribute as `{:frobnicate :row}`
/// is. Each pair checks to the same steps and the same refusals, but for
/// the word written.
#[dialog_common::test]
fn a_view_in_a_template_is_what_any_other_word_is() -> Result<()> {
    let command = "(concept :list/x :the app.list/x :as {:html any})";
    let outcome = |word: &str, template: &str| -> (usize, Vec<String>) {
        let template = template.replace("WORD", word);
        let text = format!(
            "{CONCEPTS}\n{command}\n\
             (view/html (?l :list/x ?x) (?l :list/name ?name) (?x = {template}))"
        );
        let checked = check(&analyzer().expect("an analyzer"), &text);
        let refusals = checked
            .refusals()
            .map(|refused| refused.message.replace(word, "WORD"))
            .collect();
        (checked.steps().len(), refusals)
    };
    for template in ["[:ul (WORD todo :item)]", "[:ul {:WORD :row :of ?l} ?name]"] {
        assert_eq!(
            outcome("view", template),
            outcome("frobnicate", template),
            "{template}"
        );
    }
    // And each is what it is, as strictly as when `view` was a word: the
    // form in a template is refused, `Error::Refused`, naming it, and
    // nothing of the document is kept; the attribute is an attribute,
    // accepted and kept.
    let checked = |template: &str| {
        check(
            &analyzer().expect("an analyzer"),
            &format!(
                "{CONCEPTS}\n{command}\n\
                 (view/html (?l :list/x ?x) (?l :list/name ?name) (?x = {template}))"
            ),
        )
    };
    let called = checked("[:ul (view todo :item)]");
    let refused: Vec<Error> = called
        .refusals()
        .filter_map(|refused| refused.refusal.clone())
        .collect();
    assert!(
        matches!(refused.as_slice(), [Error::Refused(why)]
            if why.starts_with("(view todo :item) in a template")),
        "{refused:?}"
    );
    assert_eq!(called.steps().len(), 0, "a refused document keeps nothing");
    let attribute = checked("[:ul {:view :row :of ?l} ?name]");
    let refused: Vec<String> = attribute
        .refusals()
        .map(|refused| refused.message.clone())
        .collect();
    assert!(refused.is_empty(), "{refused:?}");
    assert!(!attribute.steps().is_empty());
    Ok(())
}

/// `view` is no word of the notation (`track-concept.md` C35), and a
/// document's own view macro is named under a namespace, `app/view`: a
/// word without one is the dialog core's (D2). Here a rule about syntax
/// that expands to a `concept`. It checks, installs, and a select of the
/// concept it defines answers.
#[dialog_common::test]
async fn a_document_may_define_a_macro_named_app_view() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let (report, diagnostics) = notebook
        .submit(
            r#"(concept :card/title :the xyz.card/title :as text)
               (concept :card/heading :the xyz.card/heading :as {:title text})
               (deduce {:when #{(?f :syntax-form `(app/view ?head ?premise))}
                        :assert #{(?f :syntax-expansion* `(rule (deduce ?head) ?premise))}} @name :app/view)
               (app/view (?c :card/heading {:title ?t}) (?c :card/title ?t))
               (assert (card:a :card/title "one"))
               (select (?c :card/heading {:title ?t}))"#,
        )
        .await?;
    assert!(
        diagnostics.iter().all(|said| said.refusal.is_none()),
        "{diagnostics:?}"
    );
    assert_eq!(report, [r#"(card:a :card/heading {:title "one"})"#]);
    Ok(())
}

/// How far tonk's notebook and table, written in the notation, get,
/// form by form: how many forms are read, how many are refused, and how
/// many compile to a step. Alone, the notebook's eight uses of what core
/// declares (two routes, an intent, a followed command and four reads
/// of `:site/branch`) are what nothing gives a meaning;
/// with core in front, as tonk reads a component, nothing is refused. A
/// change that moves these numbers moves them here on purpose. They
/// moved when the fixtures were written in the agreed spelling: the
/// table's from (92, 0, 40), its facet concepts and the older copies of
/// the rules `table-views.clj` restated gone, the rules standing once;
/// the notebook's from (81, 4, 45) and (86, 0, 49), a claim a field
/// where an older concept held several, the same four uses refused
/// without core; and core's eighteen claims, where it had five
/// concepts, add to the table's forms. The notebook's moved again, from
/// (87, 4, 48) and (105, 0, 52), when `notebook-views.clj` stopped
/// declaring again seven claims `notebook.clj` and core declare: seven
/// forms fewer, and alone four more uses of core's `:site/branch`
/// refused; with core in front nothing is refused and the same 52 forms
/// compile. Three claims more since a concept's name needs one.
#[test]
fn it_measures_how_far_the_notebook_and_the_table_get() -> Result<()> {
    let measure = |documents: &[&str]| -> Result<(usize, usize, usize)> {
        let text = documents.join("\n");
        let checked = dialog_notation::compiler::check_forms(&analyzer()?, &text);
        for refused in checked.refusals() {
            session::spoken(&text, &refused.message);
        }
        let forms = dialog_notation::parse(&text)?.len();
        let compiled: std::collections::BTreeSet<usize> =
            checked.step_forms().iter().copied().collect();
        // A form refused for several problems is one form.
        let refused: std::collections::BTreeSet<_> = checked
            .refusals()
            .map(|refused| refused.path.first().cloned())
            .collect();
        Ok((forms, refused.len(), compiled.len()))
    };
    assert_eq!(measure(&[NOTEBOOK, NOTEBOOK_VIEWS])?, (83, 8, 44));
    assert_eq!(measure(&[CORE, NOTEBOOK, NOTEBOOK_VIEWS])?, (101, 0, 52));
    assert_eq!(measure(&[CORE, TABLE, TABLE_VIEWS])?, (86, 0, 35));
    Ok(())
}

/// To-dos with a title and authors of many values, and the claims a view reads them by.
const AUTHORS: &str = r#"
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/author :the xyz.todo/author :as text)"#;

/// Each view holding the author in its own markup, in a repeat.
const AUTHORED: &str = r#"
    ; Only the span holds the author: the span repeats.
    (concept :todo/byline :the app.todo/byline :as {:html any})
    (view/html (?t :todo/byline ?line)
      (?t :todo/title ?title)
      (?t :todo/author* ?name)
      (?line = [:li ?title ... (distinct [:span ?name])]))

    ; The li holds it too, in an attribute: the li repeats.
    (concept :todo/each :the app.todo/each :as {:html any})
    (view/html (?t :todo/each ?line)
      (?t :todo/title _)
      (?t :todo/title ?title)
      (?t :todo/author* ?name)
      (?line = [:ul ... (distinct [:li {:data-for ?name} ?title [:span ?name]])]))

    ; Two places apart hold it: each repeats, the li once.
    (concept :todo/apart :the app.todo/apart :as {:html any})
    (view/html (?t :todo/apart ?line)
      (?t :todo/title _)
      (?t :todo/author* ?name)
      (?line = [:li ... (distinct [:b ?name]) ... (distinct [:i ?name])]))"#;

/// A branch with the authors' claims, and "Buy milk" by `authors`,
/// written in that order, one commit each.
async fn authored(authors: &[&str]) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, AUTHORS).await?;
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

/// The view `asked` of the authored to-do, kept on the branch.
async fn authored_view(notebook: &Notebook, asked: &str) -> Result<Page> {
    let mut view = Page::new(notebook, &[AUTHORS, AUTHORED], asked)?;
    view.step(notebook).await?;
    Ok(view)
}

/// An author is a field of cardinality many and only the `span` holds
/// it: the `span` repeats, one per author in the order of their names,
/// under one `li`. An author retracted is one remove of its `span`.
#[dialog_common::test]
async fn it_repeats_a_span_per_author() -> Result<()> {
    let mut notebook = authored(&["Bo", "Ann"]).await?;
    let mut view = authored_view(&notebook, "(select (?t :todo/byline {:html ?line}))").await?;
    assert_eq!(
        view.html(),
        "<li>Buy milk<span>Ann</span><span>Bo</span></li>"
    );
    write(&mut notebook, r#"(retract (todo:1 :todo/author* "Bo"))"#).await?;
    let stepped = view.step(&notebook).await?;
    assert_eq!(stepped.edits, ["remove todo:1/Bo"]);
    assert_eq!(view.html(), "<li>Buy milk<span>Ann</span></li>");
    Ok(())
}

/// The `li` holds the author in an attribute and the `span` in its text:
/// the `li` is what repeats, one for each author, each with its one
/// `span`.
#[dialog_common::test]
async fn it_repeats_the_li_per_author_when_its_attribute_names_one() -> Result<()> {
    let notebook = authored(&["Ann", "Bo"]).await?;
    let view = authored_view(&notebook, "(select (?t :todo/each {:html ?line}))").await?;
    assert_eq!(
        view.html(),
        r#"<ul><li data-for="Ann">Buy milk<span>Ann</span></li><li data-for="Bo">Buy milk<span>Bo</span></li></ul>"#
    );
    Ok(())
}

/// The `b` and the `i` each hold the author and neither stands in the
/// other: each repeats on its own, and the `li` above both stands once.
#[dialog_common::test]
async fn it_repeats_disjoint_holes_apart() -> Result<()> {
    let notebook = authored(&["Ann", "Bo"]).await?;
    let view = authored_view(&notebook, "(select (?t :todo/apart {:html ?line}))").await?;
    assert_eq!(
        view.html(),
        "<li><b>Ann</b><b>Bo</b><i>Ann</i><i>Bo</i></li>"
    );
    Ok(())
}

/// Two authors never render as one: through each author added and
/// retracted, every author is shown once and no other is.
#[dialog_common::test]
async fn it_never_shows_one_author_for_several() -> Result<()> {
    let mut notebook = authored(&["Mia"]).await?;
    let mut view = authored_view(&notebook, "(select (?t :todo/byline {:html ?line}))").await?;
    let mut authors = vec!["Mia"];
    for (change, name, added) in [
        ("assert", "Zed", true),
        ("assert", "Ann", true),
        ("retract", "Mia", false),
        ("assert", "Kim", true),
    ] {
        write(
            &mut notebook,
            &format!(r#"({change} (todo:1 :todo/author* "{name}"))"#),
        )
        .await?;
        view.step(&notebook).await?;
        if added {
            authors.push(name);
        } else {
            authors.retain(|author| *author != name);
        }
        authors.sort();
        let spans: String = authors
            .iter()
            .map(|author| format!("<span>{author}</span>"))
            .collect();
        assert_eq!(view.html(), format!("<li>Buy milk{spans}</li>"));
    }
    Ok(())
}

/// The rows of `frame`, each chain's snapshot, in reverse order at every
/// level.
fn reversed(frame: Vec<Broadcast>) -> Vec<Broadcast> {
    fn reverse(rows: &mut Vec<LevelRow>) {
        rows.reverse();
        for row in rows {
            reverse(&mut row.children);
        }
    }
    frame
        .into_iter()
        .map(|broadcast| match broadcast {
            Broadcast::Snapshot(mut snapshot) => {
                reverse(&mut snapshot.rows);
                Broadcast::Snapshot(snapshot)
            }
            other => other,
        })
        .collect()
}

/// The authors written in either order render one page: the order of
/// the `span`s is the order of the names, not of the commits.
#[dialog_common::test]
async fn it_renders_the_same_for_both_orders_of_the_author_rows() -> Result<()> {
    let forward = authored(&["Ann", "Bo"]).await?;
    let backward = authored(&["Bo", "Ann"]).await?;
    let one = authored_view(&forward, "(select (?t :todo/byline {:html ?line}))").await?;
    let other = authored_view(&backward, "(select (?t :todo/byline {:html ?line}))").await?;
    assert_eq!(one.html(), other.html());
    assert_eq!(
        one.html(),
        "<li>Buy milk<span>Ann</span><span>Bo</span></li>"
    );
    // The rows of a frame, in either order, render alike.
    let subscription = subscription_of(
        &[AUTHORS, AUTHORED],
        "(select (?t :todo/byline {:html ?line}))",
    )?;
    let (places, frame) = Live::new(forward.branch.clone())
        .once(&subscription, &dialog_html::policies(), &forward.operator)
        .await?;
    let (again, _) = Live::new(forward.branch.clone())
        .once(&subscription, &dialog_html::policies(), &forward.operator)
        .await?;
    assert_eq!(
        dialog_html::render(places, frame.clone())?,
        dialog_html::render(again, reversed(frame))?
    );
    Ok(())
}

/// To-dos by authors who are entities with a name each, labels of many
/// values, and the claims a view reads them by, the label's of many
/// values and the title's of one.
const PEOPLE: &str = r#"
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/by :the xyz.todo/by :as entity)
    (concept :person/name :the xyz.person/name :as text)
    (concept :todo/label :the xyz.todo/label :as text)"#;

const PEOPLE_VIEWS: &str = r#"
    ; The author is another entity, and the span shows its name.
    (concept :todo/credits :the app.todo/credits :as {:html any})
    (view/html (?t :todo/credits ?line)
      (?t :todo/title ?title)
      (?t :todo/by* ?a)
      (?a :person/name ?name)
      (?line = [:li ?title ... (distinct [:span ?name])]))

    ; A label read by its claim of many values.
    (concept :todo/labels :the app.todo/labels :as {:html any})
    (view/html (?t :todo/labels ?line)
      (?t :todo/title ?title)
      (?t :todo/label* ?label)
      (?line = [:li ?title ... (distinct [:em ?label])]))

    ; The greatest label, elected in a concept's head.
    (concept :todo/top-label :the xyz.todo/top-label :as {:label any})
    (rule (deduce (?t :todo/top-label {:label (max ?label)}))
      (?t :todo/title _)
      (?t :todo/label* ?label))
    (concept :todo/top :the app.todo/top :as {:html any})
    (view/html (?t :todo/top ?line)
      (?t :todo/title ?title)
      (?t :todo/top-label {:label ?label})
      (?line = [:li ?title [:em ?label]]))"#;

async fn people(text: &str) -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, PEOPLE).await?;
    write(&mut notebook, text).await?;
    Ok(notebook)
}

/// Authors, each an entity with its own name: a `span` for each name, never
/// every name under every author. The repeat shows the name alone, so two
/// authors of one name are one `span`.
#[dialog_common::test]
async fn it_repeats_a_span_for_each_name_the_authors_have() -> Result<()> {
    let notebook = people(
        r#"(assert (todo:1 :todo/title "Buy milk"))
           (assert (todo:1 :todo/by* person:1))
           (assert (todo:1 :todo/by* person:2))
           (assert (todo:1 :todo/by* person:3))
           (assert (person:1 :person/name "Ann"))
           (assert (person:2 :person/name "Bob"))
           (assert (person:3 :person/name "Ann"))"#,
    )
    .await?;
    let mut view = Page::new(
        &notebook,
        &[PEOPLE, PEOPLE_VIEWS],
        "(select (?t :todo/credits {:html ?line}))",
    )?;
    view.step(&notebook).await?;
    assert_eq!(
        view.html(),
        "<li>Buy milk<span>Ann</span><span>Bob</span></li>"
    );
    Ok(())
}

/// A field stored as many values, read by a claim of many, `:todo/label*`,
/// as the engine reads it: two labels are two `em`s. (A line read in a
/// query could leave its cardinality unwritten; a claim says it by its
/// star.)
#[dialog_common::test]
async fn it_repeats_a_field_read_through_its_starred_claim() -> Result<()> {
    let notebook = people(
        r#"(assert (todo:1 :todo/title "Buy milk"))
           (assert (todo:1 :todo/label* "home"))
           (assert (todo:1 :todo/label* "soon"))"#,
    )
    .await?;
    let mut view = Page::new(
        &notebook,
        &[PEOPLE, PEOPLE_VIEWS],
        "(select (?t :todo/labels {:html ?line}))",
    )?;
    view.step(&notebook).await?;
    assert_eq!(view.html(), "<li>Buy milk<em>home</em><em>soon</em></li>");
    Ok(())
}

/// A field read under cardinality one where the store holds two values
/// (written by a primitive rule as two claims of many): the read gives
/// one, the cell's newest claim, so the view shows one `li` with one
/// title. Which of two claims of one commit is the newer is the engine's
/// to say, not the view's.
#[dialog_common::test]
async fn it_shows_one_title_where_two_are_stored_and_one_is_read() -> Result<()> {
    let notebook = people(
        r#"(induce {:when   #{(todo:1 :todo/label* "home")
                              (unless (:memory claim-many {:the :xyz.todo/title :of todo:1 :is "Buy bread"}))}
                    :assert #{(:memory claim-many {:the :xyz.todo/title :of todo:1 :is "Buy milk"})
                              (:memory claim-many {:the :xyz.todo/title :of todo:1 :is "Buy bread"})}})
           (assert (todo:1 :todo/label* "home"))"#,
    )
    .await?;
    let mut view = Page::new(
        &notebook,
        &[PEOPLE, PEOPLE_VIEWS],
        "(select (?t :todo/labels {:html ?line}))",
    )?;
    view.step(&notebook).await?;
    let shown = view.html();
    assert!(
        [
            "<li>Buy milk<em>home</em></li>",
            "<li>Buy bread<em>home</em></li>"
        ]
        .contains(&shown.as_str()),
        "{shown}"
    );
    Ok(())
}

/// Three labels, read two ways. Read plainly, they give one `em` each.
/// Read through a concept electing `(max ?label)`, they give one `em`,
/// with the greatest. The election does not redeclare the attribute,
/// which stays many; the view only knows that the read yields one row,
/// so nothing repeats.
async fn labels_read(asked: &str) -> Result<String> {
    let notebook = people(
        r#"(assert (todo:1 :todo/title "Buy milk"))
           (assert (todo:1 :todo/label* "soon"))
           (assert (todo:1 :todo/label* "home"))
           (assert (todo:1 :todo/label* "work"))"#,
    )
    .await?;
    let mut notebook = notebook;
    write(&mut notebook, PEOPLE_VIEWS).await?;
    let mut view = Page::new(&notebook, &[PEOPLE, PEOPLE_VIEWS], asked)?;
    view.step(&notebook).await?;
    Ok(view.html())
}

#[dialog_common::test]
async fn it_shows_one_value_of_a_field_read_by_max() -> Result<()> {
    assert_eq!(
        labels_read("(select (?t :todo/labels {:html ?line}))").await?,
        "<li>Buy milk<em>home</em><em>soon</em><em>work</em></li>"
    );
    assert_eq!(
        labels_read("(select (?t :todo/top {:html ?line}))").await?,
        "<li>Buy milk<em>work</em></li>"
    );
    Ok(())
}

/// The least and the greatest label, each elected in the view's own
/// read: `(min ?label)` and `(max ?label)` in a read term elect one value
/// a subject, so the label is determined by the todo and shown once.
const ELECTED: &str = r#"
    (concept :todo/least :the app.todo/least :as {:html any})
    (view/html (?t :todo/least ?line)
      (?t :todo/title ?title)
      (?t :todo/label* ?label-each) (?label = (min ?label-each))
      (?line = [:li ?title [:em ?label]]))
    (concept :todo/greatest :the app.todo/greatest :as {:html any})
    (view/html (?t :todo/greatest ?line)
      (?t :todo/title ?title)
      (?t :todo/label* ?label-each) (?label = (max ?label-each))
      (?line = [:li ?title [:em ?label]]))"#;

/// Three labels, and the view `asked` drawn over them; then a fourth,
/// "apple", the least, and the view as its subscription keeps it.
async fn elected_read(asked: &str) -> Result<(String, String)> {
    let mut notebook = people(
        r#"(assert (todo:1 :todo/title "Buy milk"))
           (assert (todo:1 :todo/label* "soon"))
           (assert (todo:1 :todo/label* "home"))
           (assert (todo:1 :todo/label* "work"))"#,
    )
    .await?;
    write(&mut notebook, ELECTED).await?;
    let mut view = Page::new(&notebook, &[PEOPLE, ELECTED], asked)?;
    view.step(&notebook).await?;
    let first = view.html();
    write(&mut notebook, r#"(assert (todo:1 :todo/label* "apple"))"#).await?;
    view.step(&notebook).await?;
    Ok((first, view.html()))
}

#[dialog_common::test]
async fn it_shows_one_value_of_a_field_read_by_min() -> Result<()> {
    let (first, then) = elected_read("(select (?t :todo/least {:html ?line}))").await?;
    assert_eq!(first, "<li>Buy milk<em>home</em></li>");
    assert_eq!(then, "<li>Buy milk<em>apple</em></li>");
    Ok(())
}

#[dialog_common::test]
async fn it_shows_one_value_of_a_field_read_in_the_view_by_max() -> Result<()> {
    let (first, then) = elected_read("(select (?t :todo/greatest {:html ?line}))").await?;
    assert_eq!(first, "<li>Buy milk<em>work</em></li>");
    assert_eq!(then, "<li>Buy milk<em>work</em></li>");
    Ok(())
}

/// The whole of a read put in markup, a list a concept holds placed
/// where an element stands, is refused where the view is defined: a
/// page draws elements and text, and a list is neither. It is refused
/// as `ShapeError::Unplaced`, the page's places laid out at the check,
/// and nothing of the document is kept or installed.
#[dialog_common::test]
async fn it_refuses_the_whole_of_a_read_put_in_markup() -> Result<()> {
    let whole = r#"
        (concept :list/x :the app.list/x :as {:html any})
        (concept :list/every :the xyz.list/every :as {:todos any})
        (rule (deduce (?l :list/every {:todos [... (distinct ?t)]})) (?l :list/name _) (?t :todo/list ?l))
        (view/html (?l :list/x ?x) (?l :list/every {:todos ?all}) (?x = [:ul ?all]))"#;
    let refused = refusal(&[CONCEPTS], whole);
    assert!(
        matches!(&refused, Error::Shape(ShapeError::Unplaced { .. })),
        "{refused:?}"
    );
    assert!(
        refused.to_string().contains("the whole of a read"),
        "{refused}"
    );
    let document = format!("{CONCEPTS}\n{whole}");
    let checked = check(&analyzer()?, &document);
    assert!(checked.steps().is_empty(), "nothing is kept");
    let mut notebook = Notebook::open().await?;
    let installed = notebook.submit(&document).await;
    assert!(
        matches!(
            installed.as_ref().map_err(|e| e.downcast_ref::<Error>()),
            Err(Some(Error::Shape(ShapeError::Unplaced { .. })))
        ),
        "{installed:?}"
    );
    Ok(())
}

/// A page that shows a channel, and the channel's messages: in a log by
/// key, and as a set.
const CHANNELS: &str = r#"
    (concept :page/shows :the xyz.page/shows :as entity)
    (concept :page/title :the xyz.page/title :as text)
    (concept :page/room :the xyz.page.room :as {text entity})
    (concept :room/name :the xyz.room/name :as text)
    (concept :room/log :the xyz.room.log :as {text entity})
    (concept :room/message :the xyz.room/message :as entity)
    (concept :message/text :the xyz.message/text :as text)
    (concept :message/by :the xyz.message/by :as entity)
    (concept :message/tag :the xyz.message/tag :as text)
    (concept :page/view :the xyz.page/view :as {:html any})"#;

/// A branch with two rooms on a page, the second empty, and the first
/// shown: its log holds "two", "one" and "two" by key.
async fn rooms() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, CHANNELS).await?;
    for fact in [
        r#"(page:1 :page/shows room:1 :page/title "Home")"#,
        r#"(page:1 :page/room {"a" room:1})"#,
        r#"(page:1 :page/room {"b" room:2})"#,
        r#"(room:1 :room/name "general")"#,
        r#"(room:2 :room/name "empty")"#,
        r#"(room:1 :room/log {"b" message:1})"#,
        r#"(room:1 :room/log {"a" message:2})"#,
        r#"(room:1 :room/log {"c" message:3})"#,
        r#"(room:1 :room/message* message:1)"#,
        r#"(room:1 :room/message* message:2)"#,
        r#"(room:1 :room/message* message:3)"#,
        r#"(message:1 :message/text "one" :message/by person:1)"#,
        r#"(message:2 :message/text "two" :message/by person:2)"#,
        r#"(message:3 :message/text "two" :message/by person:2)"#,
        r#"(message:1 :message/tag* "x")"#,
        r#"(message:1 :message/tag* "y")"#,
        r#"(person:1 :room/name "Ann")"#,
        r#"(person:2 :room/name "Bob")"#,
    ] {
        write(&mut notebook, &format!("(assert {fact})")).await?;
    }
    Ok(notebook)
}

/// The select of the page's view, and the view whose body is `premises`.
const ROOMS: &str = "(select (page:1 :page/view {:html ?view}))";

fn room_view(premises: &[&str]) -> String {
    format!("(view/html (?p :page/view ?view) {})", premises.join(" "))
}

/// The page of the view whose body is `premises`, drawn once.
async fn room_page(notebook: &Notebook, premises: &[&str]) -> Result<Page> {
    let mut page = Page::new(notebook, &[CHANNELS, &room_view(premises)], ROOMS)?;
    page.step(notebook).await?;
    Ok(page)
}

/// `items` in every order.
fn orders<'t>(items: &[&'t str]) -> Vec<Vec<&'t str>> {
    let Some((first, rest)) = items.split_first() else {
        return vec![Vec::new()];
    };
    orders(rest)
        .into_iter()
        .flat_map(|order| {
            (0..=order.len()).map(move |at| {
                let mut order = order.clone();
                order.insert(at, first);
                order
            })
        })
        .collect()
}

/// A view that shows an entity and spreads that entity's keyed collection
/// draws one row for each entry, by the key, in whatever order its
/// premises stand, and whether or not a row shows what its entry holds.
#[dialog_common::test]
async fn it_spreads_a_keyed_collection_of_an_entity_it_shows() -> Result<()> {
    let notebook = rooms().await?;
    for (value, expected) in [
        (
            "(?view = [:ul {:of ?c} ... (list [:li ?x] :by ?k)])",
            r#"<ul of="room:1"><li>two</li><li>one</li><li>two</li></ul>"#,
        ),
        (
            "(?view = [:ul {:of ?c} ... (list [:li {:data-m ?m} ?x] :by ?k)])",
            r#"<ul of="room:1"><li data-m="message:2">two</li><li data-m="message:1">one</li><li data-m="message:3">two</li></ul>"#,
        ),
    ] {
        let premises = [
            "(?p :page/shows ?c)",
            "(?c :room/log {?k ?m})",
            "(?m :message/text ?x)",
            value,
        ];
        for order in orders(&premises) {
            let page = room_page(&notebook, &order).await?;
            assert_eq!(page.html(), expected, "{order:?}");
        }
    }
    Ok(())
}

/// Such a view is kept as its entries come, move and go. Each step is
/// compared with the view drawn afresh ([`Page::step`]).
#[dialog_common::test]
async fn it_keeps_a_spread_of_an_entity_it_shows() -> Result<()> {
    let mut notebook = rooms().await?;
    let mut page = room_page(
        &notebook,
        &[
            "(?p :page/shows ?c)",
            "(?c :room/log {?k ?m})",
            "(?m :message/text ?x)",
            "(?view = [:ul {:of ?c} ... (list [:li ?x] :by ?k)])",
        ],
    )
    .await?;
    for (document, expected) in [
        (
            r#"(assert (message:4 :message/text "four")) (assert (room:1 :room/log {"aa" message:4}))"#,
            r#"<ul of="room:1"><li>two</li><li>four</li><li>one</li><li>two</li></ul>"#,
        ),
        (
            r#"(retract (room:1 :room/log {"a" message:2}))"#,
            r#"<ul of="room:1"><li>four</li><li>one</li><li>two</li></ul>"#,
        ),
        (
            r#"(assert (message:1 :message/text "uno"))"#,
            r#"<ul of="room:1"><li>four</li><li>uno</li><li>two</li></ul>"#,
        ),
        (
            r#"(assert (page:1 :page/shows room:2))"#,
            r#"<ul of="room:2"></ul>"#,
        ),
    ] {
        write(&mut notebook, document).await?;
        page.step(&notebook).await?;
        assert_eq!(page.html(), expected, "after {document}");
    }
    Ok(())
}

/// A set of what an entity the view shows holds draws every row of it once,
/// also where a row shows only what is further away. The root has one row,
/// so a variable that it took and its subject leaves open showed one of
/// them alone.
#[dialog_common::test]
async fn it_spreads_every_row_of_a_set_of_an_entity_it_shows() -> Result<()> {
    let notebook = rooms().await?;
    for (premises, expected) in [
        (
            vec!["(?c :room/message* ?m)", "(?m :message/text ?x)"],
            r#"<ul of="room:1"><li>one</li><li>two</li></ul>"#,
        ),
        (
            vec!["(?c :room/log {?k ?m})", "(?m :message/text ?x)"],
            r#"<ul of="room:1"><li>one</li><li>two</li></ul>"#,
        ),
        (
            vec![
                "(?c :room/message* ?m)",
                "(?m :message/by ?a)",
                "(?a :room/name ?x)",
            ],
            r#"<ul of="room:1"><li>Ann</li><li>Bob</li></ul>"#,
        ),
    ] {
        let mut body = vec!["(?p :page/shows ?c)"];
        body.extend(premises);
        body.push("(?view = [:ul {:of ?c} ... (distinct [:li ?x])])");
        let page = room_page(&notebook, &body).await?;
        assert_eq!(page.html(), expected, "{body:?}");
    }
    Ok(())
}

/// The same a level down: an entry's row that shows what the entry holds
/// is one row, with what a spread inside it finds, and with none.
#[dialog_common::test]
async fn it_spreads_what_the_entity_of_an_entry_holds() -> Result<()> {
    let notebook = rooms().await?;
    for (inner, spread, items) in [
        (
            "(?c :room/log {?k ?m})",
            "... (list [:li ?x] :by ?k)",
            "<li>two</li><li>one</li><li>two</li>",
        ),
        (
            "(?c :room/message* ?m)",
            "... (distinct [:li ?x])",
            "<li>one</li><li>two</li>",
        ),
    ] {
        for (shown, first, second) in [
            (" {:of ?c}", r#" of="room:1""#, r#" of="room:2""#),
            ("", "", ""),
        ] {
            let value = format!("(?view = [:div ... (list [:ul{shown} ?n {spread}] :by ?r)])");
            let body = [
                "(?p :page/title _)",
                "(?p :page/room {?r ?c})",
                "(?c :room/name ?n)",
                inner,
                "(?m :message/text ?x)",
                &value,
            ];
            let page = room_page(&notebook, &body).await?;
            assert_eq!(
                page.html(),
                format!("<div><ul{first}>general{items}</ul><ul{second}>empty</ul></div>"),
                "{body:?}"
            );
        }
    }
    Ok(())
}

/// A spread inside an entry's row reads what the entry's message holds,
/// though the row itself shows nothing of the message.
#[dialog_common::test]
async fn it_spreads_inside_a_row_that_shows_nothing_of_its_entry() -> Result<()> {
    let notebook = rooms().await?;
    let page = room_page(
        &notebook,
        &[
            "(?p :page/shows ?c)",
            "(?c :room/log {?k ?m})",
            "(?m :message/tag* ?tag)",
            "(?view = [:ul {:of ?c} ... (list [:li ... (distinct [:b ?tag])] :by ?k)])",
        ],
    )
    .await?;
    assert_eq!(
        page.html(),
        r#"<ul of="room:1"><li></li><li><b>x</b><b>y</b></li><li></li></ul>"#
    );
    Ok(())
}

/// An entity orders no rows, and the refusal names it; a spread of the one message its row is of is
/// refused at that spread, not at the row.
#[dialog_common::test]
fn it_refuses_a_spread_under_an_entity_it_shows_where_it_is_wrong() {
    let refused = |value: &str| {
        let view = room_view(&[
            "(?p :page/shows ?c)",
            "(?c :room/log {?k ?m})",
            "(?m :message/text ?x)",
            value,
        ]);
        refusal(&[CHANNELS, &view], ROOMS)
    };
    let error = refused("(?view = [:ul {:of ?c} ... (list [:li ?m] :by ?m)])");
    assert!(
        matches!(&error, Error::Shape(ShapeError::Unkeyed(_, key)) if key == "m"),
        "{error:?}"
    );
    let error =
        refused("(?view = [:ul {:of ?c} ... (list [:li ?x ... (distinct [:b ?m])] :by ?k)])");
    assert!(
        matches!(&error, Error::Shape(ShapeError::Unread(spread)) if spread == "... (distinct [:b ?m])"),
        "{error:?}"
    );
}

#[path = "support/model.rs"]
mod model;

/// The facts the views below are drawn over.
const HELD: &str = r#"
    (assert (page:1 :s/title "Home"))
    (assert (page:1 :s/one c:1))
    (assert (page:1 :s/tag* "red"))
    (assert (page:1 :s/tag* "blue"))
    (assert (page:1 :s/has* c:1))
    (assert (page:1 :s/has* c:2))
    (assert (c:1 :s/name "C"))
    (assert (c:2 :s/name "D"))
    (assert (c:1 :s/has* m:1))
    (assert (c:1 :s/has* m:2))
    (assert (c:1 :s/log {"b" m:1}))
    (assert (c:1 :s/log {"a" m:2}))
    (assert (c:1 :s/label {"b" "second"}))
    (assert (c:1 :s/label {"a" "first"}))
    (assert (m:1 :s/name "one"))
    (assert (m:2 :s/name "two"))
    (assert (m:1 :s/at "1"))
    (assert (m:2 :s/at "2"))
    (assert (m:1 :s/by c:1))
    (assert (m:2 :s/by c:2))
    (assert (m:1 :s/tag* "red"))
    (assert (m:1 :s/tag* "blue"))
    (assert (m:2 :s/tag* "red"))"#;

/// What the view with the premises `body` draws over [`HELD`], in every
/// order of them a few shuffles give.
async fn draws(body: &[&str], expected: &str) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    write(&mut notebook, HELD).await?;
    let body: Vec<String> = body.iter().map(ToString::to_string).collect();
    let mut rng = model::Rng::new(1);
    for _ in 0..6 {
        let body = rng.shuffled(&body);
        let mut page = model::page(&notebook, &body)
            .map_err(|why| anyhow::anyhow!("{why}: {}", body.join(" ")))?;
        page.step(&notebook).await?;
        assert_eq!(
            model::canon(&page.html()),
            model::canon(expected),
            "{}",
            body.join(" ")
        );
    }
    Ok(())
}

/// An entity that two repeats beside each other read, and that a row above
/// them determines, is that row's: neither ranges over the other's rows.
#[dialog_common::test]
async fn it_keeps_two_repeats_of_one_entity_apart() -> Result<()> {
    draws(
        &[
            "(?p :s/title _)",
            "(?p :s/one ?c)",
            "(?c :s/name ?n)",
            "(?c :s/log {?k ?a})",
            "(?a :s/tag* ?t)",
            "(?c :s/has* ?b)",
            "(?b :s/name ?x)",
            "(?view = [:main ?n [:div ... (distinct [:p ?t])] [:div ... (distinct [:p {:of ?b} ?x])]])",
        ],
        "<main>C<div><p>blue</p><p>red</p></div>\
         <div><p of=\"m:1\">one</p><p of=\"m:2\">two</p></div></main>",
    )
    .await?;
    draws(
        &[
            "(?p :s/title ?h)",
            "(?p :s/one ?c)",
            "(?c :s/has* ?m)",
            "(?m :s/name ?x)",
            "(?c :s/log {?k ?q})",
            "(?q :s/name ?y)",
            "(?view = [:div ?h [:section ... (distinct [:p ?x])] [:ol ... (list [:li ?y] :by ?k)]])",
        ],
        "<div>Home<section><p>one</p><p>two</p></section>\
         <ol><li>two</li><li>one</li></ol></div>",
    )
    .await
}

/// Facts for the views of the reviews of #1450: a page that holds two
/// members by one author, one of them with a tag and one without.
const FOUND: &str = r#"
    (assert (page:1 :s/title "Home"))
    (assert (page:1 :s/one e:0))
    (assert (page:1 :s/has* e:1))
    (assert (page:1 :s/has* e:2))
    (assert (page:1 :s/log {"a" l:1}))
    (assert (page:1 :s/log {"b" l:2}))
    (assert (e:0 :s/name "n0"))
    (assert (e:0 :s/has* e:1))
    (assert (e:0 :s/has* e:2))
    (assert (e:0 :s/log {"a" e:1}))
    (assert (e:0 :s/log {"b" e:2}))
    (assert (e:0 :s/block* e:1))
    (assert (e:1 :s/name "n1"))
    (assert (e:2 :s/name "n2"))
    (assert (e:1 :s/tag* "r"))
    (assert (e:1 :s/by e:3))
    (assert (e:2 :s/by e:3))
    (assert (e:1 :s/to* e:3))
    (assert (e:2 :s/to* e:3))
    (assert (e:1 :s/has* e:4))
    (assert (e:3 :s/name "n3"))
    (assert (e:3 :s/tag* "b"))
    (assert (e:4 :s/name "n4"))
    (assert (e:4 :s/inside e:1))
    (assert (l:1 :s/log {"x" e:1}))
    (assert (l:2 :s/log {"y" e:2}))"#;

/// What the view with the premises `body` draws over [`FOUND`], in every
/// order of them where there are five or fewer, and else in 60.
async fn finds(body: &[&str], expected: &str) -> Result<()> {
    finds_in(FOUND, body, expected).await
}

/// As [`finds`], over the facts of `facts`.
async fn finds_in(facts: &str, body: &[&str], expected: &str) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    write(&mut notebook, facts).await?;
    let body: Vec<String> = body.iter().map(ToString::to_string).collect();
    let mut orders: Vec<Vec<String>> = vec![Vec::new()];
    if body.len() <= 5 {
        for premise in &body {
            orders = orders
                .iter()
                .flat_map(|order| {
                    (0..=order.len()).map(|at| {
                        let mut order = order.clone();
                        order.insert(at, premise.clone());
                        order
                    })
                })
                .collect();
        }
    } else {
        let mut rng = model::Rng::new(1);
        orders = (0..60).map(|_| rng.shuffled(&body)).collect();
    }
    for body in orders {
        let mut page = model::page(&notebook, &body)
            .map_err(|why| anyhow::anyhow!("{why}: {}", body.join(" ")))?;
        page.step(&notebook).await?;
        let (drawn, expected) = (model::canon(&page.html()), model::canon(expected));
        anyhow::ensure!(
            drawn == expected,
            "drew {drawn}\n  for {expected}\n  {}",
            body.join(" ")
        );
    }
    Ok(())
}

/// A part of what a test draws. A case is drawn in up to 120 orders of its
/// premises, and a browser takes longer over all the cases of one of these
/// tests than one test may, so each is several: of eight, every eighth case is
/// of one part, and each case of one of them.
struct Part {
    at: usize,
    of: usize,
    seen: usize,
}

impl Part {
    /// The part of the test `name` among `tests`, those of the same cases.
    fn new(name: &str, tests: &[&str]) -> Self {
        let at = tests.iter().position(|test| *test == name);
        Self {
            at: at.expect("a test is among those of its cases"),
            of: tests.len(),
            seen: 0,
        }
    }

    /// As [`finds_in`], where the case is of this part.
    async fn finds_in(&mut self, facts: &str, body: &[&str], expected: &str) -> Result<()> {
        let mine = self.seen % self.of == self.at;
        self.seen += 1;
        if mine {
            finds_in(facts, body, expected).await?;
        }
        Ok(())
    }
}

/// The tests of each of these: as many parts as there are names.
macro_rules! in_parts {
    ($($cases:ident: $tests:tt,)*) => {$(
        parts!($cases $tests $tests);
    )*};
}

macro_rules! parts {
    ($cases:ident [$($test:ident),* $(,)?] $tests:tt) => {$(
        #[dialog_common::test]
        async fn $test() -> Result<()> {
            $cases(Part::new(stringify!($test), &names!($tests))).await
        }
    )*};
}

macro_rules! names {
    ([$($test:ident),* $(,)?]) => {
        [$(stringify!($test)),*]
    };
}

in_parts! {
    takes_nothing_away_for_a_condition_that_holds: [
        it_takes_nothing_away_for_a_condition_that_holds_first,
        it_takes_nothing_away_for_a_condition_that_holds_second,
        it_takes_nothing_away_for_a_condition_that_holds_third,
        it_takes_nothing_away_for_a_condition_that_holds_fourth,
        it_takes_nothing_away_for_a_condition_that_holds_fifth,
        it_takes_nothing_away_for_a_condition_that_holds_sixth,
        it_takes_nothing_away_for_a_condition_that_holds_seventh,
        it_takes_nothing_away_for_a_condition_that_holds_eighth,
    ],
    keeps_what_a_list_ties_together_whatever_other_lists_use: [
        it_keeps_what_a_list_ties_together_whatever_other_lists_use_first,
        it_keeps_what_a_list_ties_together_whatever_other_lists_use_second,
        it_keeps_what_a_list_ties_together_whatever_other_lists_use_third,
        it_keeps_what_a_list_ties_together_whatever_other_lists_use_fourth,
        it_keeps_what_a_list_ties_together_whatever_other_lists_use_fifth,
        it_keeps_what_a_list_ties_together_whatever_other_lists_use_sixth,
        it_keeps_what_a_list_ties_together_whatever_other_lists_use_seventh,
        it_keeps_what_a_list_ties_together_whatever_other_lists_use_eighth,
    ],
    keeps_a_row_with_two_ways_to_the_page_whatever_stands_inside: [
        it_keeps_a_row_with_two_ways_to_the_page_whatever_stands_inside_first,
        it_keeps_a_row_with_two_ways_to_the_page_whatever_stands_inside_second,
        it_keeps_a_row_with_two_ways_to_the_page_whatever_stands_inside_third,
        it_keeps_a_row_with_two_ways_to_the_page_whatever_stands_inside_fourth,
    ],
    asks_nothing_of_a_row_that_only_a_list_inside_it_needs: [
        it_asks_nothing_of_a_row_that_only_a_list_inside_it_needs_first,
        it_asks_nothing_of_a_row_that_only_a_list_inside_it_needs_second,
        it_asks_nothing_of_a_row_that_only_a_list_inside_it_needs_third,
        it_asks_nothing_of_a_row_that_only_a_list_inside_it_needs_fourth,
    ],
    draws_a_ring_of_premises_the_same_under_other_names: [
        it_draws_a_ring_of_premises_the_same_under_other_names_first,
        it_draws_a_ring_of_premises_the_same_under_other_names_second,
        it_draws_a_ring_of_premises_the_same_under_other_names_third,
        it_draws_a_ring_of_premises_the_same_under_other_names_fourth,
    ],
    leaves_both_ways_to_what_a_list_inside_goes_through_to_the_list: [
        it_leaves_both_ways_to_what_a_list_inside_goes_through_to_the_list_first,
        it_leaves_both_ways_to_what_a_list_inside_goes_through_to_the_list_second,
        it_leaves_both_ways_to_what_a_list_inside_goes_through_to_the_list_third,
        it_leaves_both_ways_to_what_a_list_inside_goes_through_to_the_list_fourth,
    ],
    asks_a_row_of_a_key_what_is_said_of_its_entry: [
        it_asks_a_row_of_a_key_what_is_said_of_its_entry_first,
        it_asks_a_row_of_a_key_what_is_said_of_its_entry_second,
        it_asks_a_row_of_a_key_what_is_said_of_its_entry_third,
        it_asks_a_row_of_a_key_what_is_said_of_its_entry_fourth,
    ],
    asks_an_unless_between_two_lists_through_a_room_the_page_does_not_write: [
        it_asks_an_unless_between_two_lists_through_a_room_the_page_does_not_write_first,
        it_asks_an_unless_between_two_lists_through_a_room_the_page_does_not_write_second,
        it_asks_an_unless_between_two_lists_through_a_room_the_page_does_not_write_third,
        it_asks_an_unless_between_two_lists_through_a_room_the_page_does_not_write_fourth,
    ],
    draws_a_row_once_that_can_be_reached_without_the_list_inside: [
        it_draws_a_row_once_that_can_be_reached_without_the_list_inside_first,
        it_draws_a_row_once_that_can_be_reached_without_the_list_inside_second,
        it_draws_a_row_once_that_can_be_reached_without_the_list_inside_third,
        it_draws_a_row_once_that_can_be_reached_without_the_list_inside_fourth,
    ],
    asks_each_list_every_way_to_what_the_page_determines: [
        it_asks_each_list_every_way_to_what_the_page_determines_first,
        it_asks_each_list_every_way_to_what_the_page_determines_second,
        it_asks_each_list_every_way_to_what_the_page_determines_third,
        it_asks_each_list_every_way_to_what_the_page_determines_fourth,
    ],
    draws_the_rows_that_the_four_sentences_say: [
        it_draws_the_rows_that_the_four_sentences_say_first,
        it_draws_the_rows_that_the_four_sentences_say_second,
        it_draws_the_rows_that_the_four_sentences_say_third,
        it_draws_the_rows_that_the_four_sentences_say_fourth,
    ],
    writes_in_a_row_what_the_page_writes_too: [
        it_writes_in_a_row_what_the_page_writes_too_first,
        it_writes_in_a_row_what_the_page_writes_too_second,
    ],
    ties_a_list_to_the_row_it_stands_in_whatever_other_lists_show: [
        it_ties_a_list_to_the_row_it_stands_in_whatever_other_lists_show_first,
        it_ties_a_list_to_the_row_it_stands_in_whatever_other_lists_show_second,
    ],
    draws_an_empty_list_where_its_author_has_no_name: [
        it_draws_an_empty_list_where_its_author_has_no_name_first,
        it_draws_an_empty_list_where_its_author_has_no_name_second,
    ],
}

/// Which rows a set has does not depend on the order of the premises, and
/// an item stands once whether a relation of one value or of many leads to
/// it, shown or not, with what the page shows or without.
#[dialog_common::test]
async fn it_draws_an_item_once_through_one_value_and_through_many() -> Result<()> {
    for (title, heading) in [("?h", "Home"), ("_", "")] {
        let shown = if title == "_" { "" } else { title };
        finds(
            &[
                &format!("(?p :s/title {title})"),
                "(?p :s/has* ?m)",
                "(?m :s/by ?a)",
                "(?a :s/name ?n)",
                "(?a :s/tag* ?t)",
                &format!("(?view = [:main {shown} ... (distinct [:p ?n ... (distinct [:b ?t])])])"),
            ],
            &format!("<main>{heading}<p>n3<b>b</b></p></main>"),
        )
        .await?;
    }
    for relation in [":s/by", ":s/to*"] {
        for (row, drawn) in [
            ("[:p {:of ?a}]", r#"<p of="e:3"></p>"#),
            ("[:p ?n]", "<p>n3</p>"),
        ] {
            let mut body = vec!["(?p :s/title _)".to_string(), "(?p :s/has* ?m)".into()];
            body.push(format!("(?m {relation} ?a)"));
            if row.contains("?n") {
                body.push("(?a :s/name ?n)".into());
            }
            body.push(format!("(?view = [:main ... (distinct {row})])"));
            let body: Vec<&str> = body.iter().map(String::as_str).collect();
            finds(&body, &format!("<main>{drawn}</main>")).await?;
        }
    }
    Ok(())
}

/// Two lists beside each other go the same way without knowing of each
/// other: each asks for all that the premises ask of what it shows, also
/// for what the other shows, and a list inside a row takes that on itself.
#[dialog_common::test]
async fn it_reads_for_each_list_only_what_it_needs() -> Result<()> {
    let members = [
        "(?p :s/title _)",
        "(?p :s/one ?c)",
        "(?c :s/has* ?m)",
        "(?m :s/tag* ?t)",
        "(?m :s/name ?n)",
    ];
    let with = |view: &'static str| [members.as_slice(), &[view]].concat();
    finds(
        &with("(?view = [:main {:of ?c} [:div ... (distinct [:p ?t])] [:div ... (distinct [:p ?n])]])"),
        r#"<main of="e:0"><div><p>r</p></div><div><p>n1</p></div></main>"#,
    )
    .await?;
    finds(
        &[
            "(?p :s/title _)",
            "(?p :s/has* ?s)",
            "(?s :s/tag* ?t)",
            "(?view = [:main [:div ... (distinct [:p {:of ?s}])]               [:div ... (distinct [:p {:of ?s} [:div ... (distinct [:p ?t])]])]])",
        ],
        r#"<main><div><p of="e:1"></p></div><div><p of="e:1"><div><p>r</p></div></p><p of="e:2"><div></div></p></div></main>"#,
    )
    .await?;
    finds(
        &[
            "(?p :s/title _)",
            "(?p :s/has* ?s)",
            "(?s :s/by ?a)",
            "(?i :s/inside ?s)",
            "(?view = [:main [:div ... (distinct [:p {:of ?a}])] [:div ... (distinct [:p {:of ?i}])]])",
        ],
        r#"<main><div><p of="e:3"></p></div><div><p of="e:4"></p></div></main>"#,
    )
    .await
}

/// A set that shows the key of an entry and not what it holds spreads what
/// that holds, whether or not the page shows whose entry it is.
#[dialog_common::test]
async fn it_spreads_what_an_entry_holds_under_its_key() -> Result<()> {
    for (of, drawn) in [("", ""), ("{:of ?c}", r#" of="e:0""#)] {
        finds(
            &[
                "(?p :s/title _)",
                "(?p :s/one ?c)",
                "(?c :s/log {?k ?m})",
                "(?m :s/has* ?i)",
                "(?i :s/name ?n)",
                &format!("(?view = [:main {of} ... (distinct [:p [:s ?k] [:div ... (distinct [:p ?n])]])])"),
            ],
            &format!(
                "<main{drawn}><p><s>a</s><div><p>n4</p></div></p>\
                 <p><s>b</s><div></div></p></main>"
            ),
        )
        .await?;
    }
    Ok(())
}

/// A condition on what no row shows is of the list that leads to it, and
/// joins no two lists, whatever else it names.
#[dialog_common::test]
async fn it_keeps_a_condition_on_what_no_row_shows_with_the_way_to_it() -> Result<()> {
    for of in ["?p", "?c"] {
        finds(
            &[
                "(?p :s/title _)",
                "(?p :s/one ?c)",
                "(?c :s/has* ?a)",
                "(?a :s/has* ?x)",
                &format!("(unless ({of} :s/block* ?x))"),
                "(?c :s/log {?k ?b})",
                "(?view = [:main [:div ... (distinct [:p {:of ?a}])] [:ol ... (list [:li {:of ?b}] :by ?k)]])",
            ],
            r#"<main><div><p of="e:1"></p></div><ol><li of="e:1"></li><li of="e:2"></li></ol></main>"#,
        )
        .await?;
    }
    Ok(())
}

/// Two things that a page has and two that it is linked to, all of one name.
const NAMESAKES: &str = r#"
    (assert (page:1 :s/title "Home"))
    (assert (page:1 :s/has* e:1))
    (assert (page:1 :s/has* e:2))
    (assert (page:1 :s/to* e:3))
    (assert (page:1 :s/to* e:4))
    (assert (e:1 :s/block* e:3))
    (assert (e:1 :s/name "red"))
    (assert (e:2 :s/name "red"))
    (assert (e:3 :s/name "red"))
    (assert (e:4 :s/name "red"))"#;

/// Things grouped under a text stand under one heading, since the list
/// inside tells them apart.
#[dialog_common::test]
async fn it_groups_things_under_the_text_they_have_in_common() -> Result<()> {
    finds_in(
        NAMESAKES,
        &[
            "(?p :s/title _)",
            "(?p :s/has* ?a)",
            "(?a :s/name ?t)",
            "(?view = [:main [:div ... (distinct [:p [:b ?t] [:div ... (distinct [:p {:of ?a}])]])]])",
        ],
        r#"<main><div><p><b>red</b><div><p of="e:1"></p><p of="e:2"></p></div></p></div></main>"#,
    )
    .await
}

/// A value that a formula or an equality gives stands once, however many
/// things hold what it is given.
#[dialog_common::test]
async fn it_draws_a_computed_value_once() -> Result<()> {
    for (gives, drawn) in [("(?t text-length ?n)", "3"), ("(?n = ?t)", "red")] {
        finds_in(
            NAMESAKES,
            &[
                "(?p :s/title _)",
                "(?p :s/has* ?a)",
                "(?a :s/name ?t)",
                gives,
                "(?view = [:main [:div ... (distinct [:p ?n])]])",
            ],
            &format!("<main><div><p>{drawn}</p></div></main>"),
        )
        .await?;
    }
    Ok(())
}

/// Where two reads give one value it stands once, however many pairs of
/// things hold it, and as long as one does, whichever read is written first.
#[dialog_common::test]
async fn it_draws_a_value_of_two_reads_once() -> Result<()> {
    let body = [
        "(?p :s/title _)",
        "(?p :s/has* ?a)",
        "(?a :s/name ?t)",
        "(?p :s/to* ?b)",
        "(?b :s/name ?t)",
        "(?view = [:main [:div ... (distinct [:p ?t])]])",
    ];
    let drawn = "<main><div><p>red</p></div></main>";
    finds_in(NAMESAKES, &body, drawn).await?;
    let fewer = NAMESAKES.replace("(assert (page:1 :s/to* e:4))", "");
    finds_in(&fewer, &body, drawn).await?;
    let none = fewer.replace("(assert (page:1 :s/to* e:3))", "");
    finds_in(&none, &body, "<main><div></div></main>").await
}

/// What gives a value that a row shows is read by the row that shows its
/// holder too.
#[dialog_common::test]
async fn it_reads_the_name_of_what_a_row_shows() -> Result<()> {
    finds_in(
        NAMESAKES,
        &[
            "(?p :s/title _)",
            "(?p :s/has* ?a)",
            "(?a :s/name ?t)",
            "(?view = [:main [:div ... (distinct [:p {:of ?a} ?t])]])",
        ],
        r#"<main><div><p of="e:1">red</p><p of="e:2">red</p></div></main>"#,
    )
    .await
}

/// A relation between what two lists beside each other show is asked by
/// each of them, whether it is asked for or excluded: of the things there
/// are, those that some topic of the page is so related to.
#[dialog_common::test]
async fn it_asks_a_relation_between_two_lists_of_each() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/has* e:1))
        (assert (page:1 :s/has* e:2)) (assert (page:1 :s/to* e:3)) (assert (page:1 :s/to* e:4))
        (assert (e:1 :s/block* e:3)) (assert (e:2 :s/block* e:3)) (assert (e:2 :s/block* e:4))"#;
    for (relation, drawn) in [
        (
            "(?a :s/block* ?b)",
            "<main><div><p>e:1</p><p>e:2</p></div><div><p>e:3</p><p>e:4</p></div></main>",
        ),
        (
            "(unless (?a :s/block* ?b))",
            "<main><div><p>e:1</p></div><div><p>e:4</p></div></main>",
        ),
    ] {
        let body = [
            "(?p :s/title _)",
            "(?p :s/has* ?a)",
            "(?p :s/to* ?b)",
            relation,
            "(?view = [:main [:div ... (distinct [:p ?a])] [:div ... (distinct [:p ?b])]])",
        ];
        finds_in(facts, &body, drawn).await?;
    }
    Ok(())
}

/// What a list holds is the same whether a list beside it shows what its
/// rows go through or not: an author stands once, with the links of all
/// their messages inside.
#[dialog_common::test]
async fn it_draws_a_list_alike_whatever_a_list_beside_it_shows() -> Result<()> {
    let list = r#"<div><p of="e:3"><div><p of="e:3"></p></div></p></div>"#;
    let body = [
        "(?p :s/title _)",
        "(?p :s/has* ?m)",
        "(?m :s/by ?a)",
        "(?m :s/to* ?t)",
    ];
    let shows = "[:div ... (distinct [:p {:of ?a} [:div ... (distinct [:p {:of ?t}])]])]";
    let alone = format!("(?view = [:main {shows}])");
    finds(
        &[&body[..], &[&alone]].concat(),
        &format!("<main>{list}</main>"),
    )
    .await?;
    let beside = format!("(?view = [:main {shows} [:div ... (distinct [:p {{:of ?m}}])]])");
    finds(
        &[&body[..], &[&beside]].concat(),
        &format!(r#"<main>{list}<div><p of="e:1"></p><p of="e:2"></p></div></main>"#),
    )
    .await
}

/// Two rooms of one owner, of whose four messages two are the owner's.
const OWNED: &str = r#"
    (assert (page:1 :s/title "Home"))
    (assert (page:1 :s/has* r:1))
    (assert (page:1 :s/has* r:2))
    (assert (page:1 :s/by a:1))
    (assert (page:1 :s/to* m:1))
    (assert (page:1 :s/to* m:2))
    (assert (page:1 :s/to* m:3))
    (assert (r:1 :s/by a:1))
    (assert (r:2 :s/by a:1))
    (assert (r:1 :s/to* m:1))
    (assert (r:1 :s/to* m:2))
    (assert (r:1 :s/to* m:3))
    (assert (r:2 :s/to* m:4))
    (assert (r:1 :s/tag* "x"))
    (assert (r:1 :s/tag* "y"))
    (assert (r:2 :s/tag* "z"))
    (assert (m:1 :s/tag* "x"))
    (assert (m:1 :s/tag* "y"))
    (assert (m:2 :s/tag* "y"))
    (assert (m:3 :s/block* a:1))
    (assert (a:1 :s/name "Ann"))
    (assert (m:1 :s/name "one"))
    (assert (m:2 :s/name "two"))
    (assert (m:3 :s/name "three"))
    (assert (m:4 :s/name "four"))
    (assert (m:1 :s/by a:1))
    (assert (m:2 :s/by a:1))
    (assert (m:3 :s/by a:2))
    (assert (m:4 :s/by a:2))"#;

/// Messages written by the owner of the page: a list of them holds each,
/// with the owner's name on the page, the owner or neither.
#[dialog_common::test]
async fn it_draws_a_list_that_a_loop_through_a_hidden_owner_leads_to() -> Result<()> {
    let list = "<div><p>one</p><p>two</p></div>";
    let body = [
        "(?p :s/by ?o)",
        "(?p :s/to* ?m)",
        "(?m :s/by ?o)",
        "(?m :s/name ?x)",
    ];
    finds_in(
        OWNED,
        &[
            &body[..],
            &[
                "(?o :s/name ?w)",
                "(?view = [:main [:h1 ?w] [:div ... (distinct [:p ?x])]])",
            ],
        ]
        .concat(),
        &format!("<main><h1>Ann</h1>{list}</main>"),
    )
    .await?;
    finds_in(
        OWNED,
        &[
            &body[..],
            &["(?view = [:main {:of ?o} [:div ... (distinct [:p ?x])]])"],
        ]
        .concat(),
        &format!(r#"<main of="a:1">{list}</main>"#),
    )
    .await?;
    finds_in(
        OWNED,
        &[
            &body[..],
            &[
                "(?p :s/title _)",
                "(?view = [:main [:div ... (distinct [:p ?x])]])",
            ],
        ]
        .concat(),
        &format!("<main>{list}</main>"),
    )
    .await
}

/// The same loop from each of several rows: a room stands once, with the
/// messages inside it, and with none too, whether one value or several lead
/// round.
#[dialog_common::test]
async fn it_draws_a_row_once_that_a_list_inside_it_loops_back_to() -> Result<()> {
    let view =
        "(?view = [:main [:div ... (distinct [:p {:of ?r} [:div ... (distinct [:p ?x])]])]])";
    let drawn = r#"<main><div><p of="r:1"><div><p>one</p><p>two</p></div></p><p of="r:2"><div></div></p></div></main>"#;
    for round in [
        ["(?r :s/by ?o)", "(?m :s/by ?o)"],
        ["(?r :s/tag* ?o)", "(?m :s/tag* ?o)"],
    ] {
        finds_in(
            OWNED,
            &[
                "(?p :s/title _)",
                "(?p :s/has* ?r)",
                "(?r :s/to* ?m)",
                "(?m :s/name ?x)",
                round[0],
                round[1],
                view,
            ],
            drawn,
        )
        .await?;
    }
    Ok(())
}

/// A row that is reached without what a list inside it goes through stands
/// once, and with nothing inside too, though each message leads to its room
/// as well.
async fn draws_a_row_once_that_can_be_reached_without_the_list_inside(
    mut part: Part,
) -> Result<()> {
    let facts = format!("{OWNED} (assert (m:1 :s/block* r:1)) (assert (m:2 :s/block* r:1))");
    let mut body = vec![
        "(?p :s/title _)",
        "(?p :s/has* ?r)",
        "(?p :s/to* ?m)",
        "(?m :s/block* ?r)",
        "(?m :s/name ?x)",
        "(?view = [:main [:div ... (distinct [:p {:of ?r} [:div ... (distinct [:p ?x])]])]])",
    ];
    for _ in 0..body.len() {
        body.rotate_left(1);
        for reversed in [false, true] {
            let mut body = body.clone();
            if reversed {
                body.reverse();
            }
            part.finds_in(
                &facts,
                &body,
                r#"<main><div><p of="r:1"><div><p>one</p><p>two</p></div></p><p of="r:2"><div></div></p></div></main>"#,
            )
            .await?;
        }
    }
    Ok(())
}

/// A row stands once for each thing that the list inside it hangs on, and
/// not for what else leads from there to the row: two tags that a message
/// and its item share. Whether the page determines the message, shows it
/// or has several makes no difference.
#[dialog_common::test]
async fn it_draws_a_row_once_for_what_the_list_inside_hangs_on() -> Result<()> {
    let facts = r#"
    (assert (page:1 :s/title "Home"))
    (assert (page:1 :s/one e:1))
    (assert (page:1 :s/has* e:1))
    (assert (e:1 :s/by e:2))
    (assert (e:1 :s/name "r"))
    (assert (e:1 :s/tag* "r"))
    (assert (e:1 :s/tag* "g"))
    (assert (e:3 :s/tag* "r"))
    (assert (e:3 :s/tag* "g"))"#;
    let list = r#"<div><p of="e:1"><div><p of="e:2"></p></div></p><p of="e:3"><div><p of="e:2"></p></div></p></div>"#;
    let view = "[:div ... (distinct [:p {:of ?a} [:div ... (distinct [:p {:of ?z}])]])]";
    for (leads, shows, drawn) in [
        ("(?p :s/one ?m)", "", ""),
        ("(?p :s/one ?m)", "[:b ?q]", "<b>r</b>"),
        ("(?p :s/has* ?m)", "", ""),
    ] {
        let mut body = vec![
            "(?p :s/title _)".to_string(),
            leads.to_string(),
            "(?m :s/tag* ?g)".to_string(),
            "(?a :s/tag* ?g)".to_string(),
            "(?m :s/by ?z)".to_string(),
            format!("(?view = [:main {shows} {view}])"),
        ];
        if !shows.is_empty() {
            body.push("(?m :s/name ?q)".to_string());
        }
        let body: Vec<&str> = body.iter().map(String::as_str).collect();
        finds_in(facts, &body, &format!("<main>{drawn}{list}</main>")).await?;
    }
    Ok(())
}

/// How often a row stands does not depend on whether the page shows what it
/// determines, that thing's name, or neither.
#[dialog_common::test]
async fn it_draws_a_row_once_whether_the_page_shows_a_thing_or_its_name() -> Result<()> {
    let facts = r#"
    (assert (page:1 :s/title "Home"))
    (assert (page:1 :s/one e:0))
    (assert (e:0 :s/name "r"))
    (assert (e:0 :s/has* e:1))
    (assert (e:0 :s/has* e:2))
    (assert (e:3 :s/has* e:1))
    (assert (e:3 :s/has* e:2))
    (assert (e:4 :s/has* e:3))
    (assert (e:4 :s/has* e:0))"#;
    for (shows, drawn) in [("[:b ?r]", "<b>e:0</b>"), ("[:b ?q]", "<b>r</b>"), ("", "")] {
        let view = format!(
            "(?view = [:main {shows} [:div ... (distinct [:p {{:of ?a}} [:div ... (distinct [:p {{:of ?z}}])]])]])"
        );
        finds_in(
            facts,
            &[
                "(?p :s/title _)",
                "(?p :s/one ?r)",
                "(?r :s/has* ?m)",
                "(?a :s/has* ?m)",
                "(?r :s/name ?q)",
                "(?z :s/has* ?r)",
                "(?z :s/has* ?a)",
                &view,
            ],
            &format!(
                r#"<main>{drawn}<div><p of="e:0"><div><p of="e:4"></p></div></p><p of="e:3"><div><p of="e:4"></p></div></p></div></main>"#
            ),
        )
        .await?;
    }
    Ok(())
}

/// A row that the page leads to by two ways, with lists inside that go
/// through one of them, each or none. It stands once, and never where the
/// page does not lead to it. With a list on one way the other finds it. With
/// lists of what both go through, or of what those have, both do. Where one
/// lists what its way goes through, the other finds it.
async fn keeps_a_row_with_two_ways_to_the_page_whatever_stands_inside(
    mut part: Part,
) -> Result<()> {
    let mut facts = String::new();
    for (of, relation, is) in [
        ("page:1", "title", "\"Home\""),
        ("page:1", "has*", "m:1"),
        ("page:1", "has*", "m:2"),
        ("page:1", "has*", "m:3"),
        ("page:1", "block*", "k:1"),
        ("page:1", "block*", "k:2"),
        ("page:1", "block*", "k:3"),
        ("m:1", "by", "who:ann"),
        ("m:2", "by", "who:ann"),
        ("m:3", "by", "who:bob"),
        ("k:1", "by", "who:ann"),
        ("k:2", "by", "who:ann"),
        ("k:3", "by", "who:cat"),
        ("far:1", "by", "who:eve"),
        ("m:1", "tag*", "\"m1\""),
        ("m:2", "tag*", "\"m2\""),
        ("m:3", "tag*", "\"m3\""),
        ("k:1", "tag*", "\"k1\""),
        ("k:2", "tag*", "\"k2\""),
        ("k:3", "tag*", "\"k3\""),
        ("who:ann", "name", "\"Ann\""),
        ("who:bob", "name", "\"Bob\""),
        ("who:cat", "name", "\"Cat\""),
        ("who:eve", "name", "\"Eve\""),
        ("who:zoe", "name", "\"Zoe\""),
    ] {
        facts += &format!("(assert ({of} :s/{relation} {is}))");
    }
    let (m, k) = ("[:p ?m]", "[:p ?k]");
    let (t, u) = ("[:p ?t]", "[:p ?u]");
    let (ms, ks) = ("<p>m:1</p><p>m:2</p>", "<p>k:1</p><p>k:2</p>");
    let (ts, us) = ("<p>m1</p><p>m2</p>", "<p>k1</p><p>k2</p>");
    for (lists, drawn) in [
        (vec![], vec![("ann", vec![])]),
        (vec![m], vec![("ann", vec![ms]), ("cat", vec![""])]),
        (vec![k], vec![("ann", vec![ks]), ("bob", vec![""])]),
        (vec![t], vec![("ann", vec![ts]), ("cat", vec![""])]),
        (vec![u], vec![("ann", vec![us]), ("bob", vec![""])]),
        (vec![m, k], vec![("ann", vec![ms, ks])]),
        (
            vec![m, u],
            vec![("ann", vec![ms, us]), ("cat", vec!["", "<p>k3</p>"])],
        ),
        (
            vec![t, k],
            vec![("ann", vec![ts, ks]), ("bob", vec!["<p>m3</p>", ""])],
        ),
        (vec![t, u], vec![("ann", vec![ts, us])]),
    ] {
        for named in [false, true] {
            let row = if named { "?n" } else { "?a" };
            let inside: String = lists
                .iter()
                .map(|list| format!(" [:div ... (distinct {list})]"))
                .collect();
            let mut body = vec![
                "(?p :s/title _)".to_string(),
                "(?p :s/has* ?m)".to_string(),
                "(?m :s/by ?a)".to_string(),
                "(?p :s/block* ?k)".to_string(),
                "(?k :s/by ?a)".to_string(),
                format!("(?view = [:main [:div ... (distinct [:p [:b {row}]{inside}])]])"),
            ];
            for (list, premise) in [(t, "(?m :s/tag* ?t)"), (u, "(?k :s/tag* ?u)")] {
                if lists.contains(&list) {
                    body.push(premise.into());
                }
            }
            if named {
                body.push("(?a :s/name ?n)".into());
            }
            let rows: String = drawn
                .iter()
                .map(|(who, lists)| {
                    let row = match named {
                        true => who[..1].to_uppercase() + &who[1..],
                        false => format!("who:{who}"),
                    };
                    let lists: String = lists
                        .iter()
                        .map(|list| format!("<div>{list}</div>"))
                        .collect();
                    format!("<p><b>{row}</b>{lists}</p>")
                })
                .collect();
            let body: Vec<&str> = body.iter().map(String::as_str).collect();
            part.finds_in(&facts, &body, &format!("<main><div>{rows}</div></main>"))
                .await?;
        }
    }
    Ok(())
}

/// A list is of the row it stands in and of the page, whatever a list beside
/// it or inside it shows on the way there. Two rooms of a page with three
/// messages: a message has topics, a topic is of one room, and the third has
/// none.
async fn ties_a_list_to_the_row_it_stands_in_whatever_other_lists_show(
    mut part: Part,
) -> Result<()> {
    let page = r#"
    (assert (page:1 :s/title "Home"))
    (assert (page:1 :s/block* e:1))
    (assert (page:1 :s/block* e:2))
    (assert (page:1 :s/has* m:1))
    (assert (page:1 :s/has* m:2))
    (assert (page:1 :s/has* m:3))
    (assert (m:1 :s/to* t:1))
    (assert (m:2 :s/to* t:2))
    (assert (t:1 :s/by e:1))
    (assert (t:2 :s/by e:2))
    (assert (m:1 :s/name "one"))
    (assert (m:2 :s/name "two"))
    (assert (m:3 :s/name "three"))"#;
    let row = [
        ("(distinct [:p ?x])", "<p>one</p>", "<p>two</p>"),
        // A topic beside the names, on their way to the room.
        (
            "(distinct [:p ?x])] [:div ... (distinct [:p ?t])",
            "<p>one</p></div><div><p>t:1</p>",
            "<p>two</p></div><div><p>t:2</p>",
        ),
        (
            "(distinct [:p ?m])] [:div ... (distinct [:p ?t])",
            "<p>m:1</p></div><div><p>t:1</p>",
            "<p>m:2</p></div><div><p>t:2</p>",
        ),
        // And inside each: a room and a message are both the page's, and the
        // topics of the one in the other may be none.
        (
            "(distinct [:p ?x [:div ... (distinct [:p ?t])]])",
            "<p>one<div><p>t:1</p></div></p><p>three<div></div></p><p>two<div></div></p>",
            "<p>one<div></div></p><p>three<div></div></p><p>two<div><p>t:2</p></div></p>",
        ),
    ];
    for (lists, one, two) in row {
        let view = format!("(?view = [:main ... (distinct [:p [:b ?r] [:div ... {lists}]])])");
        part.finds_in(
            page,
            &[
                "(?p :s/title _)",
                "(?p :s/block* ?r)",
                "(?p :s/has* ?m)",
                "(?m :s/to* ?t)",
                "(?t :s/by ?r)",
                "(?m :s/name ?x)",
                &view,
            ],
            &format!(
                "<main><p><b>e:1</b><div>{one}</div></p><p><b>e:2</b><div>{two}</div></p></main>"
            ),
        )
        .await?;
    }
    // Of the messages in a log that lead to a room, one is of the page: the
    // key it has in the page's log stands beside the key it has the room by.
    part.finds_in(
        r#"
    (assert (page:1 :s/title "Home"))
    (assert (page:1 :s/log {"a" m:1}))
    (assert (m:1 :s/log {"b" e:1}))
    (assert (m:2 :s/log {"c" e:1}))"#,
        &[
            "(?p :s/title _)",
            "(?p :s/log {?k ?m})",
            "(?m :s/log {?j ?r})",
            "(?view = [:main ... (distinct [:p [:b ?r] [:div ... (distinct [:p ?j])] [:div ... (distinct [:p ?k])]])])",
        ],
        "<main><p><b>e:1</b><div><p>b</p></div><div><p>a</p></div></p></main>",
    )
    .await
}

/// The premises between two rows form a ring, so a row can be found from
/// either side. The list inside asks for both, and what the variables are
/// called does not choose one.
async fn draws_a_ring_of_premises_the_same_under_other_names(mut part: Part) -> Result<()> {
    let namings = [
        ["r", "m", "a", "t", "n", "u", "b", "c", "x"],
        ["a", "x", "m", "n", "r", "b", "c", "t", "u"],
        ["x", "u", "t", "r", "c", "a", "m", "b", "n"],
        ["v6", "v12", "v1", "v3", "v5", "v10", "v11", "v8", "v7"],
        ["v2", "v5", "v6", "v7", "v8", "v10", "v9", "v11", "v12"],
    ];
    let drawn = "<main><div><p><b>e:2</b><div></div></p><p><b>e:3</b><div></div></p></div></main>";
    for [r, m, a, t, n, u, b, c, x] in namings {
        let premises = [
            "(?p :s/title _)".to_string(),
            format!("(?{r} :s/by _)"),
            format!("(?{m} :s/has* ?{r})"),
            format!("(?{m} :s/tag* ?{t})"),
            format!("(?{a} :s/tag* ?{t})"),
            format!("(?{a} :s/name ?{n})"),
            format!("(?{a} :s/tag* ?{u})"),
            format!("(?{b} :s/tag* ?{u})"),
            format!("(?{c} :s/by ?{b})"),
            format!("(?{c} :s/tag* ?{x})"),
            format!("(?{r} :s/by ?{c})"),
            format!(
                "(?view = [:main [:div ... (distinct [:p [:b ?{r}] [:div ... (distinct [:p ?{n} [:div ... (distinct [:p ?{x}])]])]])]])"
            ),
        ];
        let premises: Vec<&str> = premises.iter().map(String::as_str).collect();
        part.finds_in(
            r#"(assert (page:1 :s/title "Home")) (assert (e:2 :s/by e:4)) (assert (e:3 :s/by e:2))"#,
            &premises,
            drawn,
        )
        .await?;
        let found = r#"(assert (page:1 :s/title "Home")) (assert (e:2 :s/by e:4)) (assert (e:3 :s/by e:2))
            (assert (e:5 :s/has* e:3)) (assert (e:5 :s/has* e:6))"#;
        part.finds_in(found, &premises, drawn).await?;
    }
    Ok(())
}

/// What the page both has and lists under a key is one message of two. A
/// list of them reads that entry whatever a list or a count beside it shows
/// of it: its rows are those it has alone.
#[dialog_common::test]
async fn it_keeps_an_entry_that_ties_a_list_whoever_shows_its_key() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home"))
        (assert (page:1 :s/log {"a" e:1})) (assert (page:1 :s/log {"b" e:2}))
        (assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:3))
        (assert (e:1 :s/name "n1")) (assert (e:2 :s/name "n2")) (assert (e:3 :s/name "n3"))"#;
    let one = "<div><p>e:1</p></div>";
    for (beside, name, drawn) in [
        ("", "?m", ""),
        (
            "[:div ... (list [:p ?k] :by ?k)]",
            "?m",
            "<div><p>a</p></div>",
        ),
        (
            "[:div ... (distinct [:p ?k ?m])]",
            "?m",
            "<div><p>ae:1</p></div>",
        ),
        (
            "[:div ... (list [:p ?k] :by ?k)]",
            "?n",
            "<div><p>a</p></div>",
        ),
        ("[:p (count ?k)]", "?m", "<p>1</p>"),
    ] {
        let mut premises = vec![
            "(?p :s/title _)".to_string(),
            "(?p :s/log {?k ?m})".to_string(),
            "(?p :s/has* ?m)".to_string(),
            format!("(?view = [:main [:div ... (distinct [:p {name}])] {beside}])"),
        ];
        if name == "?n" {
            premises.push("(?m :s/name ?n)".to_string());
        }
        let premises: Vec<&str> = premises.iter().map(String::as_str).collect();
        let first = match name {
            "?n" => "<div><p>n1</p></div>",
            _ => one,
        };
        finds_in(facts, &premises, &format!("<main>{first}{drawn}</main>")).await?;
    }
    let counted = [
        "(?p :s/title _)",
        "(?p :s/log {?k ?m})",
        "(?p :s/has* ?m)",
        "(?view = [:main [:p (count ?m)] [:div ... (list [:p ?k] :by ?k)]])",
    ];
    finds_in(facts, &counted, "<main><p>1</p><div><p>a</p></div></main>").await
}

/// The page has no owner, so nothing it has is its owner's: the list is
/// empty and the page stands, also with a list of what the owner has inside
/// the row or beside it. A list inside that shows the owner takes the owner
/// on itself, and the row stands with that one empty. It makes no difference
/// whether it shows the owner, their name or what they have.
#[dialog_common::test]
async fn it_keeps_the_page_whatever_stands_inside_an_empty_list() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home"))
        (assert (page:1 :s/has* e:1)) (assert (e:1 :s/name "n1"))"#;
    let own = [
        "(?p :s/title ?t)",
        "(?p :s/has* ?m)",
        "(?m :s/by ?o)",
        "(?p :s/by ?o)",
    ];
    let inside = "[:div ... (distinct [:p ?m ... (distinct [:b ?n])])]";
    for (more, view, drawn) in [
        (&[][..], "[:div ... (distinct [:p ?m])]", "<div></div>"),
        (
            &[][..],
            "[:div ... (distinct [:p ?m ... (distinct [:b ?o])])]",
            "<div><p>e:1</p></div>",
        ),
        (&["(?o :s/name ?n)"], inside, "<div><p>e:1</p></div>"),
        (
            &["(?o :s/has* ?c)", "(?c :s/name ?n)"],
            inside,
            "<div><p>e:1</p></div>",
        ),
        (
            &["(?o :s/has* ?c)", "(?c :s/name ?n)"],
            "[:div ... (distinct [:p ?m])] [:div ... (distinct [:b ?n])]",
            "<div></div><div></div>",
        ),
    ] {
        let view = format!("(?view = [:main [:b ?t] {view}])");
        let mut premises = own.to_vec();
        premises.extend(more);
        premises.push(&view);
        let drawn = format!("<main><b>Home</b>{drawn}</main>");
        finds_in(facts, &premises, &drawn).await?;
    }
    Ok(())
}

/// Rooms and channels, by the four sentences that say which rows there are
/// (`design/views/differential-subscriptions.md`, §2): what tells rows apart
/// is what they show; a list's rows follow from the premises, the page and
/// the lists around it, and what is written inside its own row; what stands
/// beside it changes nothing; and what the page or a row determines is asked
/// by that page or row, unless a list inside shows what it leads to.
async fn draws_the_rows_that_the_four_sentences_say(mut part: Part) -> Result<()> {
    // Two rooms, one with a message; the first is the page's one channel,
    // which has no members, and nobody's note.
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one e:1))
        (assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:2))
        (assert (e:1 :s/name "general")) (assert (e:2 :s/name "random"))
        (assert (e:1 :s/has* e:3)) (assert (e:3 :s/at "hello"))
        (assert (e:3 :s/by e:4)) (assert (e:4 :s/name "ann")) (assert (e:3 :s/tag* "x"))"#;
    let rooms = "(?p :s/has* ?c) (?c :s/name ?n) (?c :s/has* ?m) (?m :s/at ?x)";
    let one = "(?p :s/one ?c) (?c :s/has* ?m) (?c :s/block* ?q)";
    let row = "(?p :s/has* ?r) (?r :s/has* ?m) (?m :s/by ?o) (?o :s/block* ?q)";
    for (premises, view, drawn) in [
        // A page has many rooms and determines none of them.
        (
            rooms.to_string(),
            "[:ul ... (distinct [:p ?n])]",
            "<ul><p>general</p></ul>",
        ),
        (
            rooms.to_string(),
            "[:ul ... (distinct [:p ?n ... (distinct [:b ?x])])]",
            "<ul><p>general<b>hello</b></p><p>random</p></ul>",
        ),
        (
            rooms.to_string(),
            "[:ul ... (distinct [:p ?n])] [:ul ... (distinct [:b ?x])]",
            "<ul><p>general</p></ul><ul><b>hello</b></ul>",
        ),
        (
            rooms.to_string(),
            "[:ul ... (distinct [:p ?n])] [:i (count ?m)]",
            "<ul><p>general</p></ul><i>1</i>",
        ),
        // Only the list goes on by its one channel: that it has a member is
        // asked by the list where nothing shows one, whether it shows the
        // messages or their texts, and by the list of members else.
        (one.to_string(), "[:ul ... (distinct [:p ?m])]", "<ul></ul>"),
        (
            format!("{one} (?m :s/at ?x)"),
            "[:ul ... (distinct [:p ?x])]",
            "<ul></ul>",
        ),
        (
            one.to_string(),
            "[:ul ... (distinct [:p ?m])] [:ul ... (distinct [:b ?q])]",
            "<ul><p>e:3</p></ul><ul></ul>",
        ),
        (
            format!("{one} (?m :s/at ?x) (?q :s/name ?n)"),
            "[:ul ... (distinct [:p ?x])] [:ul ... (distinct [:b ?n])]",
            "<ul><p>hello</p></ul><ul></ul>",
        ),
        (
            one.to_string(),
            "[:ul ... (distinct [:p ?m])] [:i (count ?q)]",
            "<ul><p>e:3</p></ul><i>0</i>",
        ),
        (
            "(?p :s/one ?c) (?c :s/has* ?m) (unless (?c :s/name \"general\"))".to_string(),
            "[:ul ... (distinct [:p ?m])]",
            "<ul></ul>",
        ),
        // So is the one author of a message to the message's row.
        (
            row.to_string(),
            "[:ul ... (distinct [:p ?m [:u ... (distinct [:b ?o])]])]",
            "<ul><p>e:3<u></u></p></ul>",
        ),
        (
            format!("{row} (?o :s/tag* ?t)"),
            "[:ul ... (distinct [:p ?m [:u ... (distinct [:b ?t])]])]",
            "<ul><p>e:3<u></u></p></ul>",
        ),
        (
            format!("{row} (?o :s/tag* ?t)"),
            "[:ul ... (distinct [:p ?m [:u ... (distinct [:b ?t])] [:u ... (distinct [:b ?q])]])]",
            "<ul><p>e:3<u></u><u></u></p></ul>",
        ),
    ] {
        let title = "(?p :s/title _)".to_string();
        let view = format!("(?view = [:main {view}])");
        let split = premises.replace(") (", ")\n(");
        let mut body: Vec<&str> = vec![&title];
        body.extend(split.lines());
        body.push(&view);
        let drawn = match drawn {
            "" => String::new(),
            drawn => format!("<main>{drawn}</main>"),
        };
        part.finds_in(facts, &body, &drawn).await?;
    }
    Ok(())
}

/// Two premises lead from a room to a thing that no row shows, and a list
/// inside goes on from there. Both are the list's, whatever holds one value,
/// whatever the list goes on by, and whether it shows an entity or a text:
/// every room stands, and the list holds what both lead to.
async fn leaves_both_ways_to_what_a_list_inside_goes_through_to_the_list(
    mut part: Part,
) -> Result<()> {
    let mut facts = r#"(assert (page:1 :s/title "Home")) (assert (a:1 :s/has* m:1))
        (assert (a:1 :s/by m:1)) (assert (a:1 :s/one m:1)) (assert (a:1 :s/tag* "m"))
        (assert (a:1 :s/name "m")) (assert (m:1 :s/tag* "t"))"#
        .to_string();
    for room in 1..=6 {
        facts += &format!("(assert (page:1 :s/has* c:{room}))");
    }
    let mut second = String::new();
    for (room, by, has) in [
        (1, Some(1), Some(1)),
        (2, Some(1), None),
        (3, None, Some(1)),
        (4, Some(1), Some(2)),
        (5, Some(2), Some(2)),
    ] {
        if let Some(by) = by {
            facts += &format!("(assert (c:{room} :s/by a:{by}))");
        }
        if let Some(has) = has {
            second += &format!("(assert (c:{room} :s/to* a:{has}))");
            second += &format!("(assert (c:{room} :s/inside a:{has}))");
            second += &format!("(assert (a:{has} :s/block* c:{room}))");
        }
    }
    let facts = facts + &second;
    for second in ["(?c :s/to* ?a)", "(?c :s/inside ?a)", "(?a :s/block* ?c)"] {
        for (on, shown, held) in [
            (&["(?a :s/has* ?x)"][..], "?x", "m:1"),
            (&["(?a :s/by ?x)"], "?x", "m:1"),
            (&["(?a :s/one ?x)"], "?x", "m:1"),
            (&["(?a :s/tag* ?x)"], "?x", "m"),
            (&["(?a :s/name ?x)"], "?x", "m"),
            (&["(?a :s/has* ?y)", "(?y :s/tag* ?x)"], "?x", "t"),
            (&[], "?a", ""),
        ] {
            let list = format!(
                "(?view = [:main ... (distinct [:p ?c [:div ... (distinct [:b {shown}])]])])"
            );
            let ways = [
                "(?p :s/title _)",
                "(?p :s/has* ?c)",
                "(?c :s/by ?a)",
                second,
            ];
            let body = [&ways[..], on, &[&list]].concat();
            let rows: Vec<String> = (1..=6)
                .map(|room| {
                    let inside = match (room, held) {
                        (1, "") => "<b>a:1</b>".to_string(),
                        (5, "") => "<b>a:2</b>".to_string(),
                        (1, held) => format!("<b>{held}</b>"),
                        _ => String::new(),
                    };
                    format!("<p>c:{room}<div>{inside}</div></p>")
                })
                .collect();
            part.finds_in(&facts, &body, &format!("<main>{}</main>", rows.concat()))
                .await?;
        }
    }
    Ok(())
}

/// That a message's owner links to who made them is asked of the row where it
/// shows the owner's name, so the owner has to be there. Where it does not, only
/// the list inside goes on by the owner, and asks it.
#[dialog_common::test]
async fn it_asks_a_row_what_leads_nowhere_from_a_thing_that_it_determines() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/has* m:1))
        (assert (page:1 :s/has* m:2)) (assert (m:1 :s/by a:1)) (assert (m:2 :s/by a:2))
        (assert (a:1 :s/name "ann")) (assert (a:2 :s/name "bob"))
        (assert (a:1 :s/by b:1)) (assert (a:2 :s/by b:1)) (assert (a:1 :s/to* b:1))
        (assert (a:1 :s/has* x:1)) (assert (a:2 :s/has* x:2))"#;
    let premises = [
        "(?p :s/title _)",
        "(?p :s/has* ?m)",
        "(?m :s/by ?a)",
        "(?a :s/name ?n)",
        "(?a :s/by ?b)",
        "(?a :s/to* ?b)",
        "(?a :s/has* ?x)",
    ];
    let list = "[:div ... (distinct [:b ?x])]";
    for (shown, drawn) in [("?m", "m:1"), ("?m ?n", "m:1ann"), ("?n", "ann")] {
        let view = format!("(?view = [:main ... (distinct [:p {shown} {list}])])");
        let other = match shown {
            "?m" => "<p>m:2<div></div></p>",
            _ => "",
        };
        let drawn = format!("<main><p>{drawn}<div><b>x:1</b></div></p>{other}</main>");
        finds_in(facts, &[&premises[..], &[&view]].concat(), &drawn).await?;
    }
    Ok(())
}

/// A row that shows an entry's key has the entry, one at each key: what is
/// said of the entry is asked by the row, whatever list stands inside it, as
/// where the row shows the entry too, and as in a keyed spread.
async fn asks_a_row_of_a_key_what_is_said_of_its_entry(mut part: Part) -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/log {"a" m:1}))
        (assert (page:1 :s/log {"b" m:2})) (assert (page:1 :s/log {"c" m:3}))
        (assert (m:1 :s/name "x")) (assert (m:3 :s/name "y"))
        (assert (m:1 :s/tag* "t")) (assert (m:2 :s/tag* "t"))"#;
    let read = ["(?p :s/title _)", "(?p :s/log {?k ?m})", "(?m :s/tag* ?t)"];
    let named = [("a", "m:1", &["t"][..]), ("c", "m:3", &[])];
    let hidden = [("b", "m:2", &["t"][..])];
    for (asks, rows) in [
        ("(?m :s/name _)", &named[..]),
        ("(unless (?m :s/name _))", &hidden),
    ] {
        for (spread, entry) in [
            ("(distinct ROW)", false),
            ("(distinct ROW)", true),
            ("(list ROW :by ?k)", false),
        ] {
            for counts in [false, true] {
                let inner = match counts {
                    true => "[:b (count ?t)]",
                    false => "[:div ... (distinct [:b ?t])]",
                };
                let shows = if entry { "?k ?m" } else { "?k" };
                let spread = spread.replace("ROW", &format!("[:p {shows} {inner}]"));
                let view = format!("(?view = [:main ... {spread}])");
                let mut drawn = String::from("<main>");
                for (key, of, tags) in rows {
                    let of = if entry { of } else { "" };
                    let inner = match counts {
                        true => format!("<b>{}</b>", tags.len()),
                        false => {
                            let tags: String =
                                tags.iter().map(|tag| format!("<b>{tag}</b>")).collect();
                            format!("<div>{tags}</div>")
                        }
                    };
                    drawn += &format!("<p>{key}{of}{inner}</p>");
                }
                drawn += "</main>";
                part.finds_in(facts, &[&read[..], &[asks, &view]].concat(), &drawn)
                    .await?;
            }
        }
    }
    Ok(())
}

/// Two lists inside the row of a key go on from the entry, which no row
/// shows, and neither asks for what the other does: so it is where the row
/// shows a room and they go on from its one owner.
#[dialog_common::test]
async fn it_keeps_two_lists_of_what_a_key_leads_to_apart() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home"))
        (assert (page:1 :s/log {"a" o:1})) (assert (page:1 :s/log {"b" o:2}))
        (assert (page:1 :s/has* r:1)) (assert (page:1 :s/has* r:2))
        (assert (r:1 :s/by o:1)) (assert (r:2 :s/by o:2))
        (assert (o:1 :s/to* x:1)) (assert (o:2 :s/to* x:2)) (assert (o:1 :s/tag* "t"))"#;
    let lists = "[:div ... (distinct [:p ?x])] [:div ... (distinct [:p ?t])]";
    let drawn = |rows: [&str; 2]| {
        let [first, second] = rows;
        format!(
            "<main><p>{first}<div><p>x:1</p></div><div><p>t</p></div></p>\
             <p>{second}<div><p>x:2</p></div><div></div></p></main>"
        )
    };
    for (ways, shown, rows) in [
        ("(?p :s/log {?k ?o})", "?k", ["a", "b"]),
        ("(?p :s/has* ?r)\n(?r :s/by ?o)", "?r", ["r:1", "r:2"]),
    ] {
        let view = format!("(?view = [:main ... (distinct [:p {shown} {lists}])])");
        let mut body = vec!["(?p :s/title _)"];
        body.extend(ways.lines());
        body.extend(["(?o :s/to* ?x)", "(?o :s/tag* ?t)", &view]);
        finds_in(facts, &body, &drawn(rows)).await?;
    }
    Ok(())
}

/// A page of a channel with an author, their boss and the boss's friend, whom
/// the channel has too. Each list draws what it shows, whichever lists stand
/// beside it or inside.
#[dialog_common::test]
async fn it_draws_lists_of_what_a_page_determines_one_after_the_other() -> Result<()> {
    let facts = r#"(assert (page:1 :s/one c:1)) (assert (c:1 :s/by a:1))
        (assert (a:1 :s/name "ann")) (assert (a:1 :s/by b:1)) (assert (b:1 :s/name "bob"))
        (assert (b:1 :s/by d:1)) (assert (c:1 :s/has* d:1))"#;
    let read = [
        "(?p :s/one ?c)",
        "(?c :s/by ?a)",
        "(?a :s/name ?n)",
        "(?a :s/by ?b)",
        "(?b :s/name ?t)",
        "(?b :s/by ?d)",
        "(?c :s/has* ?d)",
    ];
    for (lists, drawn) in [
        (
            "[:u ... (distinct [:p ?n])] [:u ... (distinct [:p ?t])] [:u ... (distinct [:p ?d])]",
            "<u><p>ann</p></u><u><p>bob</p></u><u><p>d:1</p></u>",
        ),
        (
            "[:u ... (distinct [:p ?n])] [:u ... (distinct [:p ?d])]",
            "<u><p>ann</p></u><u><p>d:1</p></u>",
        ),
        (
            "[:u ... (distinct [:p ?n])] [:u ... (distinct [:p ?t [:u ... (distinct [:p ?d])]])]",
            "<u><p>ann</p></u><u><p>bob<u><p>d:1</p></u></p></u>",
        ),
    ] {
        let view = format!("(?view = [:main [:b ?c] {lists}])");
        let drawn = format!("<main><b>c:1</b>{drawn}</main>");
        finds_in(facts, &[&read[..], &[&view]].concat(), &drawn).await?;
    }
    Ok(())
}

/// An entry stands at two keys, and a row shows the key alone. A condition
/// that every entry meets takes no row away.
#[dialog_common::test]
async fn it_keeps_each_key_of_an_entry_that_meets_a_condition() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/log {"c" m:1}))
        (assert (page:1 :s/log {"d" m:1})) (assert (page:1 :s/log {"e" m:2}))
        (assert (m:1 :s/tag* "t")) (assert (m:1 :s/name "x")) (assert (m:2 :s/name "y"))"#;
    let read = ["(?p :s/title _)", "(?p :s/log {?k ?m})"];
    let conditions = ["(?m :s/name _)", "(unless (?m :s/block* _))"];
    for asks in [&[][..], &conditions[..1], &conditions[1..], &conditions] {
        let keys = "(?view = [:main ... (distinct [:p ?k])])";
        let drawn = "<main><p>c</p><p>d</p><p>e</p></main>";
        finds_in(facts, &[&read[..], asks, &[keys]].concat(), drawn).await?;
        let tags = "(?view = [:main ... (distinct [:p ?k ... (distinct [:b ?t])])])";
        let drawn = "<main><p>c<b>t</b></p><p>d<b>t</b></p><p>e</p></main>";
        let asks = [asks, &["(?m :s/tag* ?t)", tags]].concat();
        finds_in(facts, &[&read[..], &asks].concat(), drawn).await?;
    }
    Ok(())
}

/// A keyed list inside a row stands in the order of its key, also where the
/// row hangs together with the page through the entry alone.
#[dialog_common::test]
async fn it_orders_a_list_by_the_entry_that_ties_its_row_to_the_page() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/by m:1))
        (assert (r:1 :s/tag* "t")) (assert (r:1 :s/log {"a" m:1}))
        (assert (r:2 :s/tag* "u")) (assert (r:2 :s/log {"a" m:2}))
        (assert (a:1 :s/by m:1)) (assert (a:1 :s/name "ann"))"#;
    let body = [
        "(?p :s/title _)",
        "(?r :s/tag* ?t)",
        "(?r :s/log {?k ?m})",
        "(?a :s/by ?m)",
        "(?a :s/name ?n)",
        "(?p :s/by ?m)",
        "(?view = [:main ... (distinct [:p ?t [:u ... (list [:b ?m ?n] :by ?k)]])])",
    ];
    let drawn = "<main><p>t<u><b>m:1ann</b></u></p></main>";
    finds_in(facts, &body, drawn).await
}

/// A row of who has the page's author as theirs, with a list that goes on
/// from the author: the author is the page's in the row, not the row's own.
#[dialog_common::test]
async fn it_compares_a_row_with_what_the_page_determines() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one r:1))
        (assert (r:1 :s/by a:1)) (assert (a:1 :s/name "ann")) (assert (a:1 :s/tag* "t"))
        (assert (m:1 :s/by a:1)) (assert (m:2 :s/by a:2)) (assert (a:2 :s/tag* "u"))"#;
    let read = [
        "(?p :s/title _)",
        "(?p :s/one ?r)",
        "(?r :s/by ?a)",
        "(?m :s/by ?a)",
        "(?a :s/tag* ?t)",
        "(?view = [:main ... (distinct [:p ?m ... (distinct [:b ?t])])])",
    ];
    let drawn = "<main><p>m:1<b>t</b></p><p>r:1<b>t</b></p></main>";
    for asks in [&[][..], &["(?a :s/name _)"], &["(unless (?a :s/block* _))"]] {
        finds_in(facts, &[&read[..], asks].concat(), drawn).await?;
    }
    Ok(())
}

/// The entries of a keyed list hold the page's one author. Where the page does
/// not write the author, a second way of the list's row to the author leads to
/// the entries alone: the row stands without it. Where the page writes the
/// author, the way is one between two things written, and has to hold.
#[dialog_common::test]
async fn it_keeps_a_row_whose_entries_hold_what_the_page_determines() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/by a:1))
        (assert (page:1 :s/has* m:1)) (assert (page:1 :s/has* m:2))
        (assert (m:1 :s/log {"k" a:1})) (assert (m:2 :s/log {"k" a:1}))
        (assert (m:1 :s/by b:1)) (assert (a:1 :s/has* b:1)) (assert (a:1 :s/tag* "t"))"#;
    let read = [
        "(?p :s/title _)",
        "(?p :s/by ?a)",
        "(?p :s/has* ?m)",
        "(?m :s/by ?b)",
        "(?a :s/has* ?b)",
        "(?m :s/log {?k ?a})",
        "(?a :s/tag* ?t)",
    ];
    for (writes, own) in [("", ""), ("[:i ?a]", "<i>a:1</i>")] {
        let view = format!(
            "(?view = [:main {writes} [:ul ... (distinct [:li ?m [:ol ... (list [:li ?t] :by ?k)]])]])"
        );
        let empty = if writes.is_empty() {
            "<li>m:2<ol></ol></li>"
        } else {
            ""
        };
        let rows = format!("<li>m:1<ol><li>t</li></ol></li>{empty}");
        let drawn = format!("<main>{own}<ul>{rows}</ul></main>");
        finds_in(facts, &[&read[..], &[&view]].concat(), &drawn).await?;
    }
    Ok(())
}

/// A list shows the page's author, who has no tag. The page stands with an
/// empty list, whether it writes the author too or not.
#[dialog_common::test]
async fn it_leaves_to_a_list_what_it_writes_whether_or_not_the_page_does() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/by a:1))
        (assert (a:1 :s/name "ann"))"#;
    let read = [
        "(?p :s/title _)",
        "(?p :s/by ?a)",
        "(?a :s/name ?n)",
        "(?a :s/tag* ?t)",
    ];
    for shows in ["?a", "?n"] {
        for (writes, own) in [
            ("", ""),
            ("[:i ?a]", "<i>a:1</i>"),
            ("[:i ?n]", "<i>ann</i>"),
        ] {
            let view = format!("(?view = [:main {writes} [:ul ... (distinct [:li {shows} ?t])]])");
            let drawn = format!("<main>{own}<ul></ul></main>");
            finds_in(facts, &[&read[..], &[&view]].concat(), &drawn).await?;
        }
    }
    Ok(())
}

/// A list that nothing ties to the page is found by the entry its row is,
/// whatever the names of the variables: a log whose holder has another
/// entry of another kind is no matter of the outer list.
#[dialog_common::test]
async fn it_finds_the_rows_of_a_list_by_no_order_of_names() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (m:1 :s/name "one"))
        (assert (r:1 :s/log {"a" m:1}))"#;
    for [room, key, entry, name] in [
        ["?a", "?b", "?c", "?d"],
        ["?z", "?b", "?c", "?d"],
        ["?c", "?z", "?a", "?b"],
        ["?b", "?a", "?z", "?c"],
    ] {
        let read = [
            "(?p :s/title _)".to_string(),
            format!("({room} :s/log {{{key} {entry}}})"),
            format!("({entry} :s/name {name})"),
            format!("({entry} :s/by {room})"),
            format!("({room} :s/tag* ?t)"),
            format!("(?view = [:main ... (list [:li {name} ... (distinct [:b ?t])] :by {key})])"),
        ];
        let read: Vec<&str> = read.iter().map(String::as_str).collect();
        // What an entry is by has to be there: it leads from the entry to the
        // room that holds it, and to no tag alone.
        finds_in(facts, &read, "<main></main>").await?;
        let by = format!("{facts} (assert (m:1 :s/by r:1))");
        finds_in(&by, &read, "<main><li>one</li></main>").await?;
    }
    Ok(())
}

/// A list writes again what the page writes: each row shows it, as with the
/// page not writing it.
async fn writes_in_a_row_what_the_page_writes_too(mut part: Part) -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/by a:1))
        (assert (a:1 :s/name "ann")) (assert (a:1 :s/tag* "x")) (assert (a:1 :s/tag* "y"))"#;
    let read = [
        "(?p :s/title _)",
        "(?p :s/title ?t)",
        "(?p :s/by ?a)",
        "(?a :s/tag* ?g)",
        "(?a :s/name ?n)",
    ];
    for (page, own) in [
        ("", ""),
        ("[:b ?t]", "<b>Home</b>"),
        ("[:b ?a]", "<b>a:1</b>"),
    ] {
        for (row, shows) in [
            ("[:i ?t] ?g", ["<i>Home</i>x", "<i>Home</i>y"]),
            ("[:i ?a] ?g", ["<i>a:1</i>x", "<i>a:1</i>y"]),
        ] {
            let view = format!("(?view = [:main {page} [:div ... (distinct [:p {row}])]])");
            let rows: String = shows.iter().map(|row| format!("<p>{row}</p>")).collect();
            let drawn = format!("<main>{own}<div>{rows}</div></main>");
            part.finds_in(facts, &[&read[..], &[&view]].concat(), &drawn)
                .await?;
        }
    }
    Ok(())
}

/// What the page, a list and a list inside its rows all write changes in all
/// three places while the page is live, from no data on.
#[dialog_common::test]
async fn it_changes_what_three_levels_write_in_all_of_them() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    let body = [
        "(?p :s/title ?t)",
        "(?p :s/has* ?r)",
        "(?r :s/name ?n)",
        "(?r :s/tag* ?g)",
        "(?view = [:main [:b ?t] [:ul ... (distinct [:li ?t ?n [:ol ... (distinct [:li ?t ?n ?g])]])]])",
    ];
    let mut page =
        model::page(&notebook, &body.map(String::from)).map_err(|why| anyhow::anyhow!("{why}"))?;
    for (change, drawn) in [
        ("(assert (e:1 :s/name \"den\"))", ""),
        (
            "(assert (page:1 :s/title \"Home\"))",
            "<main><b>Home</b><ul></ul></main>",
        ),
        (
            "(assert (page:1 :s/has* e:1))",
            "<main><b>Home</b><ul><li>Homeden<ol></ol></li></ul></main>",
        ),
        (
            "(assert (e:1 :s/tag* \"x\"))",
            "<main><b>Home</b><ul><li>Homeden<ol><li>Homedenx</li></ol></li></ul></main>",
        ),
        (
            "(assert (page:1 :s/title \"Away\"))",
            "<main><b>Away</b><ul><li>Awayden<ol><li>Awaydenx</li></ol></li></ul></main>",
        ),
        (
            "(assert (e:1 :s/name \"loft\"))",
            "<main><b>Away</b><ul><li>Awayloft<ol><li>Awayloftx</li></ol></li></ul></main>",
        ),
        (
            "(retract (e:1 :s/tag* \"x\"))",
            "<main><b>Away</b><ul><li>Awayloft<ol></ol></li></ul></main>",
        ),
    ] {
        write(&mut notebook, change).await?;
        page.step(&notebook).await?;
        assert_eq!(model::canon(&page.html()), model::canon(drawn), "{change}");
    }
    Ok(())
}

/// An element that shows a value that may be missing writes what the page writes
/// too: it is there once there is a value, on a page opened then as on one open
/// all along.
#[dialog_common::test]
async fn it_writes_beside_a_value_that_may_be_missing_what_the_page_writes() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    let body = [
        "(?p :s/title ?t)",
        "(?p :s/name (option ?m))",
        "(?view = [:main [:h1 ?t] (option [:a {:title ?t} ?m])])",
    ]
    .map(String::from);
    let open = |notebook: &Notebook| {
        model::page(notebook, &body).map_err(|refused| anyhow::anyhow!("{refused}"))
    };
    let mut live = open(&notebook)?;
    live.step(&notebook).await?;
    assert_eq!(live.html(), "");
    for (change, drawn) in [
        (
            "(assert (page:1 :s/title \"Home\"))",
            "<main><h1>Home</h1></main>",
        ),
        (
            "(assert (page:1 :s/name \"more\"))",
            "<main><h1>Home</h1><a title=\"Home\">more</a></main>",
        ),
        (
            "(assert (page:1 :s/title \"Away\"))",
            "<main><h1>Away</h1><a title=\"Away\">more</a></main>",
        ),
        (
            "(retract (page:1 :s/name \"more\"))",
            "<main><h1>Away</h1></main>",
        ),
    ] {
        write(&mut notebook, change).await?;
        live.step(&notebook).await?;
        let mut fresh = open(&notebook)?;
        fresh.step(&notebook).await?;
        for page in [&live, &fresh] {
            assert_eq!(model::canon(&page.html()), model::canon(drawn), "{change}");
        }
    }
    Ok(())
}

/// The outermost element of its layer that shows a missing value is left out,
/// each value taken by itself on the page as it is written. So the order of
/// the reads of such values decides nothing, and an element that shows two of
/// them is taken wherever it stands. On a page opened then as on one open all
/// along.
#[dialog_common::test]
async fn it_leaves_out_the_same_element_for_a_missing_value_in_every_order() -> Result<()> {
    let premises = [
        "(?p :s/title _)",
        "(?p :s/name (option ?n))",
        "(?p :s/at (option ?m))",
    ];
    leaves_out_the_same(
        &premises,
        &[
            (
                "[:main (option [:em [:u ?n] [:b ?m]])]",
                [
                    "<main></main>",
                    "<main></main>",
                    "<main><em><u>N</u><b>M</b></em></main>",
                    "<main></main>",
                ],
            ),
            (
                "[:main (option [:em [:b ?n ?m]])]",
                [
                    "<main></main>",
                    "<main></main>",
                    "<main><em><b>NM</b></em></main>",
                    "<main></main>",
                ],
            ),
            (
                "[:main (option [:em ?n [:b ?m]])]",
                [
                    "<main></main>",
                    "<main></main>",
                    "<main><em>N<b>M</b></em></main>",
                    "<main></main>",
                ],
            ),
            (
                "[:main (option [:em {:title ?n} [:i [:b ?m]]]) (option [:u ?m])]",
                [
                    "<main></main>",
                    "<main></main>",
                    "<main><em title=\"N\"><i><b>M</b></i></em><u>M</u></main>",
                    "<main><u>M</u></main>",
                ],
            ),
            (
                "[:main (option [:u ?n]) (option [:b ?m])]",
                [
                    "<main></main>",
                    "<main><u>N</u></main>",
                    "<main><u>N</u><b>M</b></main>",
                    "<main><b>M</b></main>",
                ],
            ),
            (
                "[:main (option ?n) (option [:em [:b ?m]])]",
                [
                    "<main></main>",
                    "<main>N</main>",
                    "<main>N<em><b>M</b></em></main>",
                    "<main><em><b>M</b></em></main>",
                ],
            ),
            (
                "[:main {:onclick (:s/both! {:n (option ?n) :m (option ?m)})} \
                 (option [:em [:b ?n ?m]]) (option [:i ?m])]",
                [
                    "<main></main>",
                    "<main></main>",
                    "<main><em><b>NM</b></em><i>M</i></main>",
                    "<main><i>M</i></main>",
                ],
            ),
        ],
    )
    .await
}

/// What a page leaves out for a missing value, a row of a list leaves out
/// inside itself.
#[dialog_common::test]
async fn it_leaves_out_the_same_element_of_a_row_in_every_order() -> Result<()> {
    let premises = [
        "(?p :s/title _)",
        "(?p :s/has* ?a)",
        "(?a :s/name (option ?n))",
        "(?a :s/at (option ?m))",
    ];
    leaves_out_the_same(
        &premises,
        &[
            (
                "[:main ... (distinct [:li ?a (option [:em [:u ?n] [:b ?m]])])]",
                [
                    "<main><li>e:1</li></main>",
                    "<main><li>e:1</li></main>",
                    "<main><li>e:1<em><u>N</u><b>M</b></em></li></main>",
                    "<main><li>e:1</li></main>",
                ],
            ),
            (
                "[:main [:ul ... (distinct [:li ?a (option [:em [:b ?n ?m]])])]]",
                [
                    "<main><ul><li>e:1</li></ul></main>",
                    "<main><ul><li>e:1</li></ul></main>",
                    "<main><ul><li>e:1<em><b>NM</b></em></li></ul></main>",
                    "<main><ul><li>e:1</li></ul></main>",
                ],
            ),
        ],
    )
    .await
}

/// Each optional member of a record is taken by itself, as a field that is
/// read by a premise of its own is.
#[dialog_common::test]
async fn it_leaves_out_what_shows_a_missing_member_of_a_record() -> Result<()> {
    let card = "(?p :s/card {:t (option ?t) :n (option ?n) :m (option ?m)})";
    leaves_out_the_same(
        &["(?p :s/title _)", card],
        &[
            (
                "[:main (option [:h1 ?t]) (option [:u ?n]) (option [:b ?m])]",
                [
                    "<main><h1>T</h1></main>",
                    "<main><h1>T</h1><u>N</u></main>",
                    "<main><h1>T</h1><u>N</u><b>M</b></main>",
                    "<main><h1>T</h1><b>M</b></main>",
                ],
            ),
            (
                "[:main (option [:em [:u ?n] [:b ?m]]) (option [:i ?m])]",
                [
                    "<main></main>",
                    "<main></main>",
                    "<main><em><u>N</u><b>M</b></em><i>M</i></main>",
                    "<main><i>M</i></main>",
                ],
            ),
            (
                "[:main {:title (option ?n)} (option ?t) (option [:b ?m])]",
                [
                    "<main>T</main>",
                    "<main title=\"N\">T</main>",
                    "<main title=\"N\">T<b>M</b></main>",
                    "<main>T<b>M</b></main>",
                ],
            ),
            (
                "[:main {:onclick (:s/both! {:n (option ?n) :m (option ?m)})} \
                 (option [:u ?n]) (option [:b ?m])]",
                [
                    "<main></main>",
                    "<main><u>N</u></main>",
                    "<main><u>N</u><b>M</b></main>",
                    "<main><b>M</b></main>",
                ],
            ),
        ],
    )
    .await?;
    // A row that shows one is left out alone: the page has the others.
    leaves_out_the_same(
        &["(?p :s/title _)", card, "(?p :s/has* ?a)"],
        &[(
            "[:main (option ?t) (option [:i ?m]) \
               ... (distinct (option [:li ?a ?n (option [:b ?m])]))]",
            [
                "<main>T</main>",
                "<main>T<li>e:1N</li></main>",
                "<main>T<i>M</i><li>e:1N<b>M</b></li></main>",
                "<main>T<i>M</i></main>",
            ],
        )],
    )
    .await
}

/// Of a field of many records, a row leaves out what its own record lacks,
/// whatever another record has.
#[dialog_common::test]
async fn it_leaves_out_what_a_record_of_many_lacks() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    write(
        &mut notebook,
        r#"(assert (page:1 :s/title "T"))
           (assert (page:1 :s/cards* {:t "T" :n "A"}))
           (assert (page:1 :s/cards* {:t "T" :m "B"}))"#,
    )
    .await?;
    let body = [
        "(?p :s/title _)",
        "(?p :s/cards* {:t ?t :n (option ?n) :m (option ?m)})",
        "(?view = [:main ... (distinct [:li ?t (option [:u ?n]) (option [:b ?m])])])",
    ];
    let mut page =
        model::page(&notebook, &body.map(String::from)).map_err(|told| anyhow::anyhow!(told))?;
    page.step(&notebook).await?;
    assert_eq!(
        model::canon(&page.html()),
        model::canon("<main><li>T<b>B</b></li><li>T<u>A</u></li></main>")
    );
    Ok(())
}

/// A count and a list say what they say alone, whatever a list beside them
/// shows and whether a member has a value for it. The list leaves out what
/// shows a missing value, and nothing else does.
#[dialog_common::test]
async fn it_counts_what_has_no_value_that_a_list_beside_shows() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    write(
        &mut notebook,
        r#"(rule (deduce (?p :s/card {:t (option ?t) :n (option ?n) :m (option ?m)}))
             (?p :s/at ?t) (?p :s/name (option ?n)) (?p :s/tag (option ?m)))
           (assert (page:1 :s/title "T")) (assert (e:1 :s/title "I"))
           (assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:2))
           (assert (e:1 :s/block* e:1)) (assert (e:1 :s/block* e:2))
           (assert (e:1 :s/at "A")) (assert (e:2 :s/at "B"))"#,
    )
    .await?;
    let field = [
        "(?p :s/title _)",
        "(?p :s/has* ?a)",
        "(?a :s/name (option ?n))",
    ];
    let texts = [&field[..], &["(?a :s/at ?t)"]].concat();
    let record = [
        &field[..2],
        &["(?a :s/card {:t (option ?t) :n (option ?n)})"],
    ]
    .concat();
    let inner = [
        "(?p :s/title _)",
        "(?p :s/has* ?a)",
        "(?a :s/title _)",
        "(?a :s/block* ?b)",
        "(?b :s/name (option ?n))",
    ];
    // What stands before the list, and what the list shows.
    let page =
        |before: &str, row: &str| format!("(?view = [:main {before} [:ul ... (distinct {row})]])");
    let views: [(&[&str], String, &str, [&str; 2]); 8] = [
        (
            &field,
            page("[:p (count ?a)]", "[:li ?a (option [:b ?n])]"),
            "<p>2</p>",
            ["<li>e:1<b>N</b></li>", "<li>e:2</li>"],
        ),
        (
            &field,
            page("[:p (count ?a)]", "(option [:li ?a ?n])"),
            "<p>2</p>",
            ["<li>e:1N</li>", ""],
        ),
        (
            &field,
            page("[:ol ... (distinct [:i ?a])]", "[:li ?a (option [:b ?n])]"),
            "<ol><i>e:1</i><i>e:2</i></ol>",
            ["<li>e:1<b>N</b></li>", "<li>e:2</li>"],
        ),
        (
            &texts,
            page("[:p (count ?t)]", "(option [:li ?t ?n])"),
            "<p>2</p>",
            ["<li>AN</li>", ""],
        ),
        (
            &texts,
            page("[:ol ... (distinct [:i ?t])]", "[:li ?a (option [:b ?n])]"),
            "<ol><i>A</i><i>B</i></ol>",
            ["<li>e:1<b>N</b></li>", "<li>e:2</li>"],
        ),
        (
            &record,
            page("[:p (count ?a)]", "[:li ?a (option [:b ?n])]"),
            "<p>2</p>",
            ["<li>e:1<b>N</b></li>", "<li>e:2</li>"],
        ),
        // A handler is given the value, missing or not.
        (
            &field,
            page(
                "[:p (count ?a)]",
                "[:li {:onclick (:s/both! {:n (option ?n) :m (option ?n)})} ?a (option [:b ?n])]",
            ),
            "<p>2</p>",
            ["<li>e:1<b>N</b></li>", "<li>e:2</li>"],
        ),
        // The same of a list in a row.
        (
            &inner,
            "(?view = [:main ... (distinct [:div ?a [:p (count ?b)] \
               [:ul ... (distinct (option [:li ?b ?n]))]])])"
                .into(),
            "<div>e:1<p>2</p>",
            ["<li>e:1N</li>", ""],
        ),
    ];
    let mut open = Vec::new();
    for (premises, view, before, rows) in &views {
        for order in orders_of(&premises[1..]) {
            let written = premises[..1].iter().chain(&order);
            let mut body: Vec<String> = written.map(ToString::to_string).collect();
            body.push(view.clone());
            let live = model::page(&notebook, &body)
                .map_err(|refused| anyhow::anyhow!("{body:?}: {refused}"))?;
            open.push((body, live, before, rows));
        }
    }
    for (has, change) in [
        (true, r#"(assert (e:1 :s/name "N"))"#),
        (false, r#"(retract (e:1 :s/name "N"))"#),
        (true, r#"(assert (e:1 :s/name "N"))"#),
    ] {
        write(&mut notebook, change).await?;
        for (body, live, before, [with, without]) in &mut open {
            live.step(&notebook).await?;
            let mut fresh = model::page(&notebook, body).map_err(|told| anyhow::anyhow!(told))?;
            fresh.step(&notebook).await?;
            // Without its value the first member is as the second is.
            let first = match has {
                true => with.to_string(),
                false => without.replace("e:2", "e:1"),
            };
            let end = if before.starts_with("<div>") {
                "</div>"
            } else {
                ""
            };
            let drawn = format!("<main>{before}<ul>{first}{without}</ul>{end}</main>");
            for (page, how) in [(&*live, "live"), (&fresh, "fresh")] {
                assert_eq!(
                    model::canon(&page.html()),
                    model::canon(&drawn),
                    "{how}, after {change:?}: {body:?}"
                );
            }
        }
    }
    Ok(())
}

/// What an element that may be left out shows tells the rows of its list
/// apart, as it does where the value is always there: two items of one text
/// and two notes are two rows, each with its own element, and never one row
/// with two. The rows stand in the order of what they show, in the row's own
/// order, and one without the element before one with it.
#[dialog_common::test]
async fn it_keeps_a_row_for_each_item_an_element_that_may_be_left_out_shows() -> Result<()> {
    let page = |row: &str, name: &str| -> Vec<String> {
        [
            "(?p :s/title _)",
            "(?p :s/has* ?i)",
            "(?i :s/at ?t)",
            "(?i :s/tag* ?g)",
            name,
            &format!("(?view = [:main ... (distinct {row})])"),
        ]
        .iter()
        // Only a row that shows the tag reads it.
        .filter(|premise| row.contains("?g") || !premise.contains("?g"))
        .map(ToString::to_string)
        .collect()
    };
    let facts = r#"(assert (page:1 :s/title "T"))
        (assert (page:1 :s/has* a:1)) (assert (page:1 :s/has* a:2)) (assert (page:1 :s/has* a:3))
        (assert (a:1 :s/at "Milk")) (assert (a:2 :s/at "Milk")) (assert (a:3 :s/at "Eggs"))
        (assert (a:1 :s/tag* "x")) (assert (a:1 :s/tag* "y")) (assert (a:2 :s/tag* "x"))
        (assert (a:3 :s/tag* "x"))
        (assert (a:1 :s/name "fat")) (assert (a:2 :s/name "oat")) (assert (a:3 :s/name "big"))"#;
    // Each row with the element of a:1, of a:2 and of a:3.
    for (row, elements) in [
        (
            "[:li ?t (option [:em ?n])]",
            ["<em>fat</em>", "<em>oat</em>", "<em>big</em>"],
        ),
        (
            "[:li ?t (option [:em ?n ?i])]",
            ["<em>fata:1</em>", "<em>oata:2</em>", "<em>biga:3</em>"],
        ),
        (
            "[:li ?t (option [:em ?n ?i]) (option [:b ?n])]",
            [
                "<em>fata:1</em><b>fat</b>",
                "<em>oata:2</em><b>oat</b>",
                "<em>biga:3</em><b>big</b>",
            ],
        ),
        (
            "[:li ?t (option [:div [:em ?i] [:b ?n]])]",
            [
                "<div><em>a:1</em><b>fat</b></div>",
                "<div><em>a:2</em><b>oat</b></div>",
                "<div><em>a:3</em><b>big</b></div>",
            ],
        ),
        ("[:li ?t (option [:em ?n ?i ?g])]", ["", "", ""]),
    ] {
        let mut notebook = Notebook::open().await?;
        write(&mut notebook, model::DOC).await?;
        write(&mut notebook, facts).await?;
        let may = page(row, "(?i :s/name (option ?n))");
        let always = page(row, "(?i :s/name ?n)");
        let mut rng = model::Rng::new(7);
        let mut pages = Vec::new();
        for _ in 0..6 {
            let mut page = model::page(&notebook, &rng.shuffled(&may))
                .map_err(|told| anyhow::anyhow!("{row}: {told}"))?;
            page.step(&notebook).await?;
            pages.push(page);
        }
        let mut every = model::page(&notebook, &always).map_err(|told| anyhow::anyhow!(told))?;
        every.step(&notebook).await?;
        for page in &pages {
            assert_eq!(
                model::canon(&page.html()),
                model::canon(&every.html()),
                "{row}"
            );
        }
        if row.contains("?g") {
            continue;
        }
        // A row that writes the item is one of the item while the element that
        // does is there, and one that does not is one of the text and the note.
        let of_item = row.contains("?i");
        let drawn = |[one, two, three]: [&str; 3]| {
            let mut rows = vec![("Milk", one), ("Milk", two), ("Eggs", three)];
            match of_item {
                true => rows.sort_by_key(|(text, element)| match element.is_empty() {
                    true => (false, *text),
                    false => (true, ""),
                }),
                false => rows.sort(),
            }
            rows.dedup();
            let rows = rows
                .iter()
                .map(|(text, note)| format!("<li>{text}{note}</li>"));
            model::canon(&format!("<main>{}</main>", rows.collect::<String>()))
        };
        let [one, two, three] = elements;
        for (change, elements) in [
            ("(assert (page:1 :s/title \"U\"))", [one, two, three]),
            ("(retract (a:1 :s/name \"fat\"))", ["", two, three]),
            ("(retract (a:3 :s/name \"big\"))", ["", two, ""]),
            ("(assert (a:1 :s/name \"fat\"))", [one, two, ""]),
            ("(retract (a:2 :s/name \"oat\"))", [one, "", ""]),
            ("(retract (a:1 :s/name \"fat\"))", ["", "", ""]),
            ("(assert (a:2 :s/name \"oat\"))", ["", two, ""]),
        ] {
            write(&mut notebook, change).await?;
            for page in &mut pages {
                page.step(&notebook).await?;
                assert_eq!(
                    model::canon(&page.html()),
                    drawn(elements),
                    "{row}: {change}"
                );
            }
            let mut afresh = model::page(&notebook, &may).map_err(|told| anyhow::anyhow!(told))?;
            afresh.step(&notebook).await?;
            assert_eq!(
                model::canon(&afresh.html()),
                drawn(elements),
                "{row}: {change}"
            );
        }
    }
    Ok(())
}

/// A thing with two notes is one row with the element twice: a value of a field
/// of many that may be missing tells no row apart, whether something else reads
/// it too or not. A member of a record does, being part of what the record is.
#[dialog_common::test]
async fn it_repeats_an_element_for_each_value_that_may_be_missing() -> Result<()> {
    let of = ["(?p :s/title _)", "(?p :s/has* ?i)", "(?i :s/at ?t)"];
    let tag = "(?i :s/tag* (option ?g))";
    let facts = [
        r#"(assert (page:1 :s/has* a:1)) (assert (page:1 :s/has* a:2))"#,
        r#"(assert (a:1 :s/at "Milk")) (assert (a:2 :s/at "Eggs"))"#,
        r#"(assert (a:1 :s/tag* "x")) (assert (a:1 :s/tag* "y"))"#,
    ];
    let row = ["<li>Eggs</li>", "<li>Milk<em>x</em><em>y</em></li>"];
    let view = "[:main ... (distinct [:li ?t (option [:em ?g])])]";
    let mut body = of.to_vec();
    body.push(tag);
    draws_in_every_order(&body, view, &facts, &row).await?;
    body.push("(unless (?p :s/title ?g))");
    draws_in_every_order(&body, view, &facts, &row).await?;
    let records = [
        r#"(assert (page:1 :s/cards* {:t "T" :n "A"}))"#,
        r#"(assert (page:1 :s/cards* {:t "T" :n "C"}))"#,
    ];
    let cards = "(?p :s/cards* {:t ?t :n (option ?n) :m (option ?m)})";
    draws_in_every_order(
        &[of[0], cards],
        "[:main ... (distinct [:li ?t (option [:b ?n])])]",
        &records,
        &["<li>T<b>A</b></li>", "<li>T<b>C</b></li>"],
    )
    .await
}

/// The rows a page of `body` draws in every order of its premises, live from
/// before `writes` and after each, and afresh after them all, sorted: each
/// is `drawn` at the last.
async fn draws_in_every_order(
    body: &[&str],
    view: &str,
    writes: &[&str],
    drawn: &[&str],
) -> Result<()> {
    fn rows(page: &str) -> Vec<String> {
        let mut rows: Vec<String> = page
            .trim_start_matches("<main>")
            .trim_end_matches("</main>")
            .split_inclusive("</li>")
            .map(ToString::to_string)
            .collect();
        rows.sort();
        rows
    }
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    write(&mut notebook, r#"(assert (page:1 :s/title "T"))"#).await?;
    let bodies: Vec<Vec<String>> = orders_of(body)
        .into_iter()
        .map(|order| {
            let mut written: Vec<String> = order.iter().map(ToString::to_string).collect();
            written.push(format!("(?view = {view})"));
            written
        })
        .collect();
    let page = |notebook: &Notebook, body: &[String]| {
        model::page(notebook, body).map_err(|told| anyhow::anyhow!("{body:?}: {told}"))
    };
    let mut open = Vec::new();
    for body in &bodies {
        open.push((body, page(&notebook, body)?));
    }
    for change in writes {
        write(&mut notebook, change).await?;
        for (body, live) in &mut open {
            live.step(&notebook).await?;
            let mut fresh = page(&notebook, body)?;
            fresh.step(&notebook).await?;
            assert_eq!(
                rows(&live.html()),
                rows(&fresh.html()),
                "{body:?} after {change}"
            );
        }
    }
    for (body, live) in &open {
        assert_eq!(rows(&live.html()), drawn, "{body:?}");
    }
    Ok(())
}

/// A record of a field of many that lacks a member is drawn without it,
/// whatever other record agrees in the rest and has one, and in whatever
/// order the premises stand. So is a value of a field of many a handler
/// sends as well: each row shows its own.
#[dialog_common::test]
async fn it_draws_no_member_of_another_record() -> Result<()> {
    let title = "(?p :s/title _)";
    let cards = "(?p :s/cards* {:t ?t :n (option ?n) :m (option ?m)})";
    let view = "[:main ... (distinct [:li ?t (option [:u ?n]) (option [:b ?m])])]";
    let records = [
        r#"(assert (page:1 :s/cards* {:t "T"}))"#,
        r#"(assert (page:1 :s/cards* {:t "T" :m "B"}))"#,
        r#"(assert (page:1 :s/cards* {:t "T" :n "A"}))"#,
        r#"(assert (page:1 :s/cards* {:t "T" :n "A" :m "C"}))"#,
    ];
    let all = [
        "<li>T</li>",
        "<li>T<b>B</b></li>",
        "<li>T<u>A</u></li>",
        "<li>T<u>A</u><b>C</b></li>",
    ];
    draws_in_every_order(&[title, cards], view, &records, &all).await?;
    let mut back = records.to_vec();
    back.push(r#"(retract (page:1 :s/cards* {:t "T"}))"#);
    draws_in_every_order(&[title, cards], view, &back, &all[1..]).await?;

    // Another field read as the same value says which records there are.
    let at = "(?p :s/at (option ?m))";
    draws_in_every_order(&[title, cards, at], view, &records[..2], &["<li>T</li>"]).await?;
    let mut said = records[..2].to_vec();
    said.push(r#"(assert (page:1 :s/at "B"))"#);
    draws_in_every_order(&[title, cards, at], view, &said, &["<li>T<b>B</b></li>"]).await?;

    // What else reads the member leads to no other record.
    draws_in_every_order(
        &[title, cards, "({:source ?m :fallback \"-\"} coalesce ?x)"],
        "[:main ... (distinct [:li ?t ?x (option [:u ?n]) (option [:b ?m])])]",
        &records,
        &[
            "<li>T-</li>",
            "<li>T-<u>A</u></li>",
            "<li>TB<b>B</b></li>",
            "<li>TC<u>A</u><b>C</b></li>",
        ],
    )
    .await?;
    let mut said = records.to_vec();
    said.push(r#"(assert (page:1 :s/at "B"))"#);
    draws_in_every_order(
        &[title, cards, "(unless (?p :s/at ?m))"],
        view,
        &said,
        &[all[0], all[2], all[3]],
    )
    .await?;

    draws_in_every_order(
        &[title, "(?p :s/has* ?a)", "(?a :s/tag* (option ?n))"],
        "[:main ... (distinct [:li {:onclick (:s/both! {:n (option ?n) :m \"c\"})} ?a (option [:u ?n])])]",
        &[
            "(assert (page:1 :s/has* e:1))",
            r#"(assert (e:1 :s/tag* "x"))"#,
            r#"(assert (e:1 :s/tag* "y"))"#,
        ],
        &["<li>e:1<u>x</u></li>", "<li>e:1<u>y</u></li>"],
    )
    .await
}

/// A list draws a value of a record once, whatever list stands beside it, in
/// either order, and whichever other member that one shows. One member of a
/// record does not hold another, so records that agree in it are one row, as
/// two things with one name are.
#[dialog_common::test]
async fn it_draws_a_value_of_a_record_once_beside_a_list_of_another() -> Result<()> {
    let title = "(?p :s/title _)";
    let (both, shared) = ("<p>A</p>", "<q>B</q><q>D</q>");
    for (cards, field) in [
        ("(?p :s/full* {:t _ :n ?n :m ?m})", "s/full"),
        (
            "(?p :s/cards* {:t _ :n (option ?n) :m (option ?m)})",
            "s/cards",
        ),
    ] {
        let record = |m: &str| format!(r#"(page:1 :{field}* {{:t "T" :n "A" :m "{m}"}})"#);
        let writes = [
            format!("(assert {})", record("B")),
            format!("(assert {})", record("D")),
            format!("(assert {})", record("E")),
            format!("(retract {})", record("E")),
        ];
        let writes = writes.each_ref().map(String::as_str);
        // What may be missing is marked.
        let marked = |view: &str| match cards.contains("option") {
            true => view
                .replace(
                    "[:p ?n ... (distinct [:q ?m])]",
                    "(option [:p ?n ... (distinct [:q ?m])])",
                )
                .replace("[:p ?n])", "(option [:p ?n]))")
                .replace("(list [:p ?n] :by", "(list (option [:p ?n]) :by")
                .replace("[:q ?m]", "(option [:q ?m])"),
            false => view.to_string(),
        };
        for (view, drawn) in [
            (
                "[:main ... (distinct [:p ?n]) ... (distinct [:q ?m])]",
                format!("{both}{shared}"),
            ),
            (
                "[:main ... (distinct [:q ?m]) ... (distinct [:p ?n])]",
                format!("{shared}{both}"),
            ),
            (
                "[:main ... (distinct [:p ?n ... (distinct [:q ?m])])]",
                format!("<p>A{shared}</p>"),
            ),
            (
                "[:main (count ?n) ... (distinct [:q ?m])]",
                format!("1{shared}"),
            ),
            // Not a set, and a row for each title all the same.
            (
                "[:main ... (list [:p ?n] :by ?t) ... (distinct [:q ?m])]",
                format!("{both}{shared}"),
            ),
            (
                "[:main ... (distinct [:q ?m]) ... (list [:p ?n] :by ?t)]",
                format!("{shared}{both}"),
            ),
            (
                "[:main ... (list [:p ?n] :by ?t) (count ?m)]",
                format!("{both}2"),
            ),
        ] {
            let view = marked(view);
            let cards = match view.contains("?t") {
                true => cards.replace(":t _", ":t ?t"),
                false => cards.to_string(),
            };
            draws_in_every_order(&[title, &cards], &view, &writes, &[&drawn]).await?;
        }
        let titled = cards.replace(":t _", ":t ?t");
        draws_in_every_order(
            &[title, &titled],
            &marked(
                "[:main ... (distinct [:li ?t ... (distinct [:p ?n]) ... (distinct [:q ?m])])]",
            ),
            &writes,
            &[&format!("<li>T{both}{shared}</li>")],
        )
        .await?;
    }
    draws_in_every_order(
        &[title, "(?p :s/has* ?a)", "(?a :s/name ?n)", "(?a :s/at ?m)"],
        "[:main ... (distinct [:p ?n]) ... (distinct [:q ?m])]",
        &[
            r#"(assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:2))"#,
            r#"(assert (e:1 :s/name "A" :s/at "B")) (assert (e:2 :s/name "A" :s/at "D"))"#,
        ],
        &["<p>A</p><q>B</q><q>D</q>"],
    )
    .await
}

/// A keyed list has a row for each thing that shows a value, and for each
/// layer, where the record names the thing or the layer as a member too.
#[dialog_common::test]
async fn it_draws_a_row_for_each_thing_that_is_a_member_of_its_record() -> Result<()> {
    let title = "(?p :s/title _)";
    let things = [
        r#"(assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:2))"#,
        r#"(assert (e:1 :s/rec {:id e:1 :n "A" :m "B"}))"#,
        r#"(assert (e:2 :s/rec {:id e:2 :n "A" :m "B"}))"#,
    ];
    let layers = [
        r#"(assert (page:1 :s/lay* {:id memory: :n "A" :m "B"}))"#,
        r#"(assert (page:1 :s/lay* {:id session: :n "A" :m "B"} :in :session))"#,
    ];
    let thing = [title, "(?p :s/has* ?a)", "(?a :s/rec {:id ?a :n ?n :m ?m})"];
    let layer = [title, "(?p :s/lay* {:id ?l :n ?n :m ?m} :in ?l)"];
    let twice = |row: &str| format!("{row}{row}");
    for (view, drawn) in [
        ("[:main ... (list [:p ?n] :by ?n)]", twice("<p>A</p>")),
        ("[:main ... (list [:p ?n] :by ?m)]", twice("<p>A</p>")),
        ("[:main ... (list [:p ?n ?m] :by ?n)]", twice("<p>AB</p>")),
        (
            "[:main ... (list [:p ?n] :by ?n) ... (distinct [:q ?m])]",
            format!("{}<q>B</q>", twice("<p>A</p>")),
        ),
        (
            "[:main ... (list [:p ?n] :by ?n) (count ?m)]",
            format!("{}1", twice("<p>A</p>")),
        ),
    ] {
        draws_in_every_order(&thing, view, &things, &[&drawn]).await?;
        draws_in_every_order(&layer, view, &layers, &[&drawn]).await?;
    }
    // One that names another thing is a member as any is: two rows where they
    // show it, and one where they show the same.
    let others = [
        r#"(assert (page:1 :s/lay* {:id e:1 :n "A" :m "B"}))"#,
        r#"(assert (page:1 :s/lay* {:id e:2 :n "A" :m "B"}))"#,
    ];
    let other = [title, "(?p :s/lay* {:id ?a :n ?n :m ?m})"];
    for (view, drawn) in [
        ("[:main ... (list [:p ?n] :by ?n)]", "<p>A</p>"),
        (
            "[:main ... (list [:p {:title ?a} ?n] :by ?n)]",
            r#"<p title="e:1">A</p><p title="e:2">A</p>"#,
        ),
    ] {
        draws_in_every_order(&other, view, &others, &[drawn]).await?;
    }
    Ok(())
}

/// A row is told apart by what it shows, and not by what a row inside it shows
/// of the same record: records of one title stand under it once, with a row for
/// each that has the members, as where the members are always there. A title
/// whose records lack them stands with none. What an element of the outer row
/// shows, there or not, tells it apart as ever.
#[dialog_common::test]
async fn it_groups_records_by_what_the_outer_row_shows() -> Result<()> {
    let title = "(?p :s/title _)";
    let cards = "(?p :s/cards* {:t ?t :n (option ?n) :m (option ?m)})";
    let records = [
        r#"(assert (page:1 :s/cards* {:t "T" :n "A" :m "B"}))"#,
        r#"(assert (page:1 :s/cards* {:t "T" :n "C" :m "D"}))"#,
        r#"(assert (page:1 :s/cards* {:t "T"}))"#,
        r#"(assert (page:1 :s/cards* {:t "U"}))"#,
    ];
    draws_in_every_order(
        &[title, cards],
        "[:main ... (distinct [:li ?t ... (distinct (option [:p ?n ?m]))])]",
        &records,
        &["<li>T<p>AB</p><p>CD</p></li>", "<li>U</li>"],
    )
    .await?;
    draws_in_every_order(
        &[title, cards],
        "[:main ... (distinct [:li ?t ... (distinct (option [:p ?n])) \
           ... (distinct (option [:q ?m]))])]",
        &records,
        &["<li>T<p>A</p><p>C</p><q>B</q><q>D</q></li>", "<li>U</li>"],
    )
    .await?;
    draws_in_every_order(
        &[title, cards],
        "[:main ... (distinct [:li ?t (option [:b ?m]) ... (distinct (option [:p ?n]))])]",
        &records,
        &[
            "<li>T</li>",
            "<li>T<b>B</b><p>A</p></li>",
            "<li>T<b>D</b><p>C</p></li>",
            "<li>U</li>",
        ],
    )
    .await?;
    draws_in_every_order(
        &[title, cards],
        "[:main ... (distinct [:li ?t \
           ... (distinct (option [:p ?n ... (distinct (option [:q ?m]))]))])]",
        &records,
        &["<li>T<p>A<q>B</q></p><p>C<q>D</q></p></li>", "<li>U</li>"],
    )
    .await?;
    let mut more = records.to_vec();
    more.push(r#"(assert (page:1 :s/cards* {:t "U" :n "A"}))"#);
    draws_in_every_order(
        &[title, cards],
        "[:main ... (distinct [:li ?t ... (distinct (option [:p ?n (option [:b ?m])]))])]",
        &more,
        &[
            "<li>T<p>A<b>B</b></p><p>C<b>D</b></p></li>",
            "<li>U<p>A</p></li>",
        ],
    )
    .await?;
    // Lists beside each other: each shows what it has, whatever another lacks.
    let beside = [
        r#"(assert (page:1 :s/cards* {:t "T" :n "A"}))"#,
        r#"(assert (page:1 :s/cards* {:t "T" :m "B"}))"#,
        r#"(assert (page:1 :s/cards* {:t "U" :m "D"}))"#,
        r#"(assert (page:1 :s/cards* {:t "V"}))"#,
    ];
    let view = "[:main ... (distinct [:li ?t ... (distinct (option [:p ?n])) \
           ... (distinct (option [:q ?m]))])]";
    for (records, drawn) in [
        (&beside[..1], &["<li>T<p>A</p></li>"][..]),
        (
            &beside[..],
            &[
                "<li>T<p>A</p><q>B</q></li>",
                "<li>U<q>D</q></li>",
                "<li>V</li>",
            ],
        ),
    ] {
        draws_in_every_order(&[title, cards], view, records, drawn).await?;
    }
    Ok(())
}

/// Over records that have every member, a page draws the same whether it reads
/// them `(option …)` or not: what may be missing changes only what is drawn
/// where it is.
#[dialog_common::test]
async fn it_draws_optional_members_that_are_there_as_required_ones() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    write(&mut notebook, r#"(assert (page:1 :s/title "P"))"#).await?;
    for [t, n, m] in [
        ["T", "A", "B"],
        ["T", "C", "D"],
        ["T", "A", "D"],
        ["U", "A", "B"],
        ["U", "D", "A"],
    ] {
        for field in ["cards", "full"] {
            let record = format!("{{:t {t:?} :n {n:?} :m {m:?}}}");
            let fact = format!("(assert (page:1 :s/{field}* {record}))");
            write(&mut notebook, &fact).await?;
        }
    }
    let mut wrong = Vec::new();
    // Each row, and the same with what may be missing marked.
    for (row, marked) in [
        ("[:li ?t ?n ?m]", "[:li ?t (option ?n) (option ?m)]"),
        (
            "[:li ?t [:u ?n] [:b ?m]]",
            "[:li ?t (option [:u ?n]) (option [:b ?m])]",
        ),
        (
            "[:li [:u ?n] ?t [:b ?m \"-\" ?n]]",
            "[:li (option [:u ?n]) ?t (option [:b ?m \"-\" ?n])]",
        ),
        (
            "[:li [:u ?n ?t] [:b ?m]]",
            "[:li (option [:u ?n ?t]) (option [:b ?m])]",
        ),
        ("[:li ?t [:b ?m]]", "[:li ?t (option [:b ?m])]"),
        (
            "[:li ?t ... (distinct [:p ?n ?m])]",
            "[:li ?t ... (distinct (option [:p ?n ?m]))]",
        ),
        (
            "[:li ?t ... (distinct [:p ?n]) ... (distinct [:q ?m])]",
            "[:li ?t ... (distinct (option [:p ?n])) ... (distinct (option [:q ?m]))]",
        ),
        (
            "[:li ?t ... (distinct [:p ?n]) ... (distinct [:q ?n ?m])]",
            "[:li ?t ... (distinct (option [:p ?n])) ... (distinct (option [:q ?n ?m]))]",
        ),
        (
            "[:li ?t [:b ?m] ... (distinct [:p ?n])]",
            "[:li ?t (option [:b ?m]) ... (distinct (option [:p ?n]))]",
        ),
        (
            "[:li ?t [:b ?m] ... (distinct [:p ?m ?n])]",
            "[:li ?t (option [:b ?m]) ... (distinct (option [:p ?m ?n]))]",
        ),
        (
            "[:li ?t ... (distinct [:p ?n ... (distinct [:q ?m])])]",
            "[:li ?t ... (distinct (option [:p ?n ... (distinct (option [:q ?m]))]))]",
        ),
        (
            "[:li ?t ... (distinct [:p ?n [:b ?m]])]",
            "[:li ?t ... (distinct (option [:p ?n (option [:b ?m])]))]",
        ),
        (
            "[:li ?t [:div [:u ?n] ... (distinct [:q ?m])]]",
            "[:li ?t (option [:div [:u ?n] ... (distinct (option [:q ?m]))])]",
        ),
        (
            "[:li ?n ... (distinct [:p ?t [:b ?m]])]",
            "(option [:li ?n ... (distinct [:p ?t (option [:b ?m])])])",
        ),
        (
            "[:li ?t [:u ?n] ... (distinct [:p [:b ?m] ?t])]",
            "[:li ?t (option [:u ?n]) ... (distinct [:p (option [:b ?m]) ?t])]",
        ),
    ] {
        let mut drawn = Vec::new();
        for read in [
            "(?p :s/full* {:t ?t :n ?n :m ?m})",
            "(?p :s/cards* {:t ?t :n (option ?n) :m (option ?m)})",
            "(?p :s/cards* {:m (option ?m) :n (option ?n) :t ?t})",
        ] {
            let row = if read.contains("(option") {
                marked
            } else {
                row
            };
            let body = [
                "(?p :s/title _)".to_string(),
                read.to_string(),
                format!("(?view = [:main ... (distinct {row})])"),
            ];
            let page = model::page(&notebook, &body);
            let mut page = page.map_err(|told| anyhow::anyhow!("{body:?}: {told}"))?;
            page.step(&notebook).await?;
            drawn.push(page.html());
        }
        if drawn.iter().any(|page| *page != drawn[0]) {
            wrong.push(format!("{row}\n  {}", drawn.join("\n  ")));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A row that shows only what may be missing, each in an element of its own,
/// is told by none of them: it is refused, of fields and of a record's
/// members, naming the row as written and what to do, and doing it is
/// accepted.
#[dialog_common::test]
fn it_refuses_a_row_told_only_by_what_may_be_missing() -> Result<()> {
    let analyzer = analyzer()?;
    let refusal = |premises: &str, row: &str| {
        let text = format!(
            "{}
             (view/html (?p :s/view ?view) (?p :s/title _) {premises}
               (?view = [:main ... (distinct {row})]))",
            model::DOC
        );
        check(&analyzer, &text)
            .refusals()
            .map(|told| (told.refusal.clone(), told.message.clone()))
            .next()
    };
    let cards = "(?p :s/cards* {:t ?t :n (option ?n) :m (option ?m)})";
    let fields = "(?p :s/has* ?a) (?a :s/name (option ?n)) (?a :s/at (option ?m))";
    let row = "[:li (option [:u ?n]) (option [:b ?m])]";
    for (premises, instead) in [
        (cards, "show a member that is always there"),
        (
            fields,
            "show a value that is always there, or mark the whole row",
        ),
    ] {
        let refused = refusal(premises, row);
        assert!(
            matches!(
                &refused,
                Some((Some(Error::Shape(ShapeError::Nameless { shown, .. })), message))
                    if shown == "?n, ?m" && message.contains(instead) && message.contains(row)
            ),
            "{premises}: {refused:?}"
        );
    }
    let required = "(?p :s/has* ?a) (?a :s/name ?n) (?a :s/at (option ?m))";
    for (premises, row) in [
        (cards, "[:li ?t (option [:u ?n]) (option [:b ?m])]"),
        (fields, "[:li ?a (option [:u ?n]) (option [:b ?m])]"),
        (required, row),
    ] {
        let refused = refusal(premises, row);
        assert!(refused.is_none(), "{premises} {row}: {refused:?}");
    }
    Ok(())
}

/// What reads the value beside it changes nothing: the element that shows
/// it is left out where it is missing, and what the other premise says of a
/// missing value is still said.
#[dialog_common::test]
async fn it_leaves_out_an_element_whatever_else_reads_its_value() -> Result<()> {
    let name = "(?p :s/name (option ?n))";
    let or = "({:source ?n :fallback \"-\"} coalesce ?x)";
    leaves_out_the_same(
        &["(?p :s/title _)", name, or],
        &[
            (
                "[:main {:title ?x} (option [:u ?n])]",
                [
                    "<main title=\"-\"></main>",
                    "<main title=\"N\"><u>N</u></main>",
                    "<main title=\"N\"><u>N</u></main>",
                    "<main title=\"-\"></main>",
                ],
            ),
            (
                "[:main {:title ?x} (option ?n)]",
                [
                    "<main title=\"-\"></main>",
                    "<main title=\"N\">N</main>",
                    "<main title=\"N\">N</main>",
                    "<main title=\"-\"></main>",
                ],
            ),
        ],
    )
    .await?;
    leaves_out_the_same(
        &["(?p :s/title _)", name, or, "(?p :s/has* ?a)"],
        &[(
            "[:main ?x (option [:u ?n]) ... (distinct (option [:li ?a ?n]))]",
            [
                "<main>-</main>",
                "<main>N<u>N</u><li>e:1N</li></main>",
                "<main>N<u>N</u><li>e:1N</li></main>",
                "<main>-</main>",
            ],
        )],
    )
    .await?;
    leaves_out_the_same(
        &["(?p :s/title _)", name, "(unless (?n = \"M\"))"],
        &[(
            "[:main (option [:u ?n])]",
            [
                "<main></main>",
                "<main><u>N</u></main>",
                "<main><u>N</u></main>",
                "<main></main>",
            ],
        )],
    )
    .await?;
    // A handler of the page is given the value, missing or not.
    leaves_out_the_same(
        &["(?p :s/title ?t)", name, "(?p :s/has* ?a)"],
        &[(
            "[:main {:onclick (:s/both! {:n (option ?n) :m ?t})} [:p ?t] \
               ... (distinct (option [:li ?a ?n]))]",
            [
                "<main><p>T</p></main>",
                "<main><p>T</p><li>e:1N</li></main>",
                "<main><p>T</p><li>e:1N</li></main>",
                "<main><p>T</p></main>",
            ],
        )],
    )
    .await
}

/// Of three values that may be missing, two shown in one element and one of
/// those in another too, each is taken by itself.
#[dialog_common::test]
async fn it_leaves_out_the_same_element_for_three_missing_values_in_every_order() -> Result<()> {
    let premises = [
        "(?p :s/one _)",
        "(?p :s/title (option ?t))",
        "(?p :s/name (option ?n))",
        "(?p :s/at (option ?m))",
    ];
    leaves_out_the_same(
        &premises,
        &[(
            "[:main (option [:em [:u ?n] [:b ?t ?m]]) (option [:i ?n])]",
            [
                "<main></main>",
                "<main><i>N</i></main>",
                "<main><em><u>N</u><b>TM</b></em><i>N</i></main>",
                "<main></main>",
            ],
        )],
    )
    .await
}

/// What a page leaves out for a missing value, a row of a list in a list
/// leaves out inside itself.
#[dialog_common::test]
async fn it_leaves_out_the_same_element_of_an_inner_row_in_every_order() -> Result<()> {
    let premises = [
        "(?p :s/title _) (?p :s/has* ?a)",
        "(?a :s/block* ?b)",
        "(?b :s/name (option ?n))",
        "(?b :s/at (option ?m))",
    ];
    leaves_out_the_same(
        &premises,
        &[(
            "[:main ... (distinct [:ul ?a ... (distinct [:li ?b (option [:em [:u ?n] [:b ?m]])])])]",
            [
                "<main><ul>e:1<li>e:1</li></ul></main>",
                "<main><ul>e:1<li>e:1</li></ul></main>",
                "<main><ul>e:1<li>e:1<em><u>N</u><b>M</b></em></li></ul></main>",
                "<main><ul>e:1<li>e:1</li></ul></main>",
            ],
        )],
    )
    .await
}

/// Whether every view of `shown`, over `premises` with all but the first in
/// every order, draws what stands beside it: with neither value, with `n`,
/// with both, and with `m`.
async fn leaves_out_the_same(premises: &[&str], shown: &[(&str, [&str; 4])]) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    write(
        &mut notebook,
        r#"(rule (deduce (?p :s/card {:t (option ?t) :n (option ?n) :m (option ?m)}))
             (?p :s/title ?t) (?p :s/name (option ?n)) (?p :s/at (option ?m)))"#,
    )
    .await?;
    write(
        &mut notebook,
        r#"(assert (page:1 :s/title "T")) (assert (page:1 :s/has* e:1))
           (assert (page:1 :s/one e:1)) (assert (e:1 :s/block* e:1))"#,
    )
    .await?;
    let mut open = Vec::new();
    for (view, drawn) in shown {
        for order in orders_of(&premises[1..]) {
            let written = premises[..1].iter().chain(&order);
            let mut body: Vec<String> = written.map(ToString::to_string).collect();
            body.push(format!("(?view = {view})"));
            let live = model::page(&notebook, &body)
                .map_err(|refused| anyhow::anyhow!("{body:?}: {refused}"))?;
            open.push((body, live, drawn));
        }
    }
    let changes = [
        (0, ""),
        (
            1,
            r#"(assert (page:1 :s/name "N")) (assert (e:1 :s/name "N"))"#,
        ),
        (2, r#"(assert (page:1 :s/at "M")) (assert (e:1 :s/at "M"))"#),
        (
            3,
            r#"(retract (page:1 :s/name "N")) (retract (e:1 :s/name "N"))"#,
        ),
        (
            0,
            r#"(retract (page:1 :s/at "M")) (retract (e:1 :s/at "M"))"#,
        ),
    ];
    for (now, change) in changes {
        if !change.is_empty() {
            write(&mut notebook, change).await?;
        }
        for (body, live, drawn) in &mut open {
            live.step(&notebook).await?;
            let mut fresh = model::page(&notebook, body).map_err(|told| anyhow::anyhow!(told))?;
            fresh.step(&notebook).await?;
            for (page, how) in [(&*live, "live"), (&fresh, "fresh")] {
                assert_eq!(
                    model::canon(&page.html()),
                    model::canon(drawn[now]),
                    "{how}, after {change:?}: {body:?}"
                );
            }
        }
    }
    Ok(())
}

/// `premises` in every order.
fn orders_of<'a>(premises: &[&'a str]) -> Vec<Vec<&'a str>> {
    premises.iter().fold(vec![Vec::new()], |orders, premise| {
        orders
            .iter()
            .flat_map(|order| {
                (0..=order.len()).map(|at| {
                    let mut order = order.clone();
                    order.insert(at, *premise);
                    order
                })
            })
            .collect()
    })
}

/// An `unless` between two lists that stand beside each other takes away the
/// rows it is about, whether or not the page writes the room that the second
/// list is reached through, and however far away that room is.
async fn asks_an_unless_between_two_lists_through_a_room_the_page_does_not_write(
    mut part: Part,
) -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/tag* "t"))
        (assert (page:1 :s/has* a:1)) (assert (page:1 :s/has* a:2))
        (assert (page:1 :s/one r:1)) (assert (r:1 :s/one q:1)) (assert (r:1 :s/has* q:1))
        (assert (r:1 :s/has* b:1)) (assert (q:1 :s/has* b:1))
        (assert (a:1 :s/by b:1)) (assert (a:2 :s/by b:9)) (assert (b:1 :s/name "b"))"#;
    let lists = "[:div ... (distinct [:p ?a])] [:div ... (distinct [:p ?b])]";
    let apart = "<div><p>a:2</p></div><div><p>b:1</p></div>";
    for way in [
        &["(?p :s/one ?r)", "(?r :s/has* ?b)", "(?b :s/name _)"][..],
        &["(?p :s/one ?r)", "(?r :s/one ?q)", "(?q :s/has* ?b)"],
        &["(?p :s/one ?r)", "(?r :s/has* ?q)", "(?q :s/has* ?b)"],
    ] {
        for (view, drawn) in [
            (
                format!("(?view = [:main {lists}])"),
                format!("<main>{apart}</main>"),
            ),
            (
                format!("(?view = [:main [:b ?r] {lists}])"),
                format!("<main><b>r:1</b>{apart}</main>"),
            ),
            (
                format!("(?p :s/tag* ?t) (?view = [:main ... (distinct [:li ?t {lists}])])"),
                format!("<main><li>t{apart}</li></main>"),
            ),
        ] {
            let mut body = vec!["(?p :s/title _)", "(?p :s/has* ?a)"];
            body.extend(way);
            body.push("(unless (?a :s/by ?b))");
            body.push(&view);
            part.finds_in(facts, &body, &drawn).await?;
        }
    }
    Ok(())
}

/// A list tied by an `unless` to one beside it goes by what that one has: a
/// condition of the other's entry, itself an `unless` too, leaves nothing to go
/// with, whether or not the other list is written.
#[dialog_common::test]
async fn it_asks_an_unless_between_two_lists_of_what_the_other_has() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/has* a:1))
        (assert (page:1 :s/has* a:2)) (assert (page:1 :s/one r:1))
        (assert (r:1 :s/has* b:1)) (assert (r:1 :s/has* b:2)) (assert (b:1 :s/tag* "r"))
        (assert (b:2 :s/tag* "g")) (assert (a:1 :s/by b:2)) (assert (a:2 :s/by b:1))"#;
    let (first, second) = (
        "[:div ... (distinct [:p ?a])]",
        "[:div ... (distinct [:p ?b])]",
    );
    for says in [r#"(unless (?b :s/tag* "r"))"#, r#"(?b :s/tag* "g")"#] {
        for (lists, drawn) in [
            (first.to_string(), "<div><p>a:2</p></div>"),
            (
                format!("{first} {second}"),
                "<div><p>a:2</p></div><div><p>b:2</p></div>",
            ),
        ] {
            let body = [
                "(?p :s/title _)",
                "(?p :s/has* ?a)",
                "(?p :s/one ?r)",
                "(?r :s/has* ?b)",
                "(unless (?a :s/by ?b))",
                says,
                &format!("(?view = [:main {lists}])"),
            ];
            finds_in(facts, &body, &format!("<main>{drawn}</main>")).await?;
        }
    }
    Ok(())
}

/// A list shows the name of the page, or of a row, beside its tags. One with
/// no name stands with an empty list, as where the list shows the name alone.
#[dialog_common::test]
async fn it_leaves_to_a_list_the_name_it_shows_beside_what_tells_its_rows_apart() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/tag* "t"))
        (assert (page:1 :s/has* r:1)) (assert (r:1 :s/tag* "t"))
        (assert (page:1 :s/has* r:2)) (assert (r:2 :s/tag* "t")) (assert (r:2 :s/name "two"))"#;
    for shows in ["?n", "?t ?n", "?n ?t"] {
        let page = [
            "(?p :s/title _)",
            "(?p :s/tag* ?t)",
            "(?p :s/name ?n)",
            &format!("(?view = [:main [:ul ... (distinct [:b {shows}])]])"),
        ];
        finds_in(facts, &page, "<main><ul></ul></main>").await?;
        let row = [
            "(?p :s/title _)",
            "(?p :s/has* ?r)",
            "(?r :s/tag* ?t)",
            "(?r :s/name ?n)",
            &format!("(?view = [:main ... (distinct [:li ?r [:ul ... (distinct [:b {shows}])]])])"),
        ];
        let two = shows
            .replace("?n", "two")
            .replace("?t", "t")
            .replace(' ', "");
        let drawn = format!("<main><li>r:1<ul></ul></li><li>r:2<ul><b>{two}</b></ul></li></main>");
        finds_in(facts, &row, &drawn).await?;
    }
    Ok(())
}

/// Two lists of a room that the rule names have nothing to do with each
/// other, though both begin at it: one is empty and the other is not. What
/// is asked of the room alone is asked by the page.
#[dialog_common::test]
async fn it_keeps_lists_of_a_named_room_apart() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (c:1 :s/title "Room"))
        (assert (c:1 :s/tag* "t"))"#;
    let read = ["(?p :s/title _)", "(c:1 :s/has* ?m)", "(c:1 :s/tag* ?t)"];
    for (asked, drawn) in [
        ("(c:1 :s/title _)", "<main><u></u><u><b>t</b></u></main>"),
        ("(c:1 :s/one _)", ""),
    ] {
        let view = "(?view = [:main [:u ... (distinct [:b ?m])] [:u ... (distinct [:b ?t])]])";
        finds_in(facts, &[&read[..], &[asked, view]].concat(), drawn).await?;
    }
    Ok(())
}

/// The page's author has no tag. A list of their name asks for one, and the
/// page does where it shows the author. A list beside it of who has the tag too
/// takes that on itself.
#[dialog_common::test]
async fn it_asks_for_a_tag_where_nothing_beside_shows_who_has_it() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/by a:1))
        (assert (a:1 :s/name "ann")) (assert (m:1 :s/tag* "t"))"#;
    let read = [
        "(?p :s/title _)",
        "(?p :s/by ?a)",
        "(?a :s/name ?n)",
        "(?a :s/tag* ?t)",
        "(?m :s/tag* ?t)",
    ];
    for writes in ["", "[:i ?a]"] {
        for beside in ["", "[:u ... (distinct [:b ?m])]"] {
            let view = format!("(?view = [:main {writes} [:u ... (distinct [:b ?n])] {beside}])");
            let drawn = match (writes, beside) {
                ("", "") => "<main><u></u></main>",
                (_, "") => "",
                ("", _) => "<main><u><b>ann</b></u><u></u></main>",
                _ => "<main><i>a:1</i><u><b>ann</b></u><u></u></main>",
            };
            finds_in(facts, &[&read[..], &[&view]].concat(), drawn).await?;
        }
    }
    Ok(())
}

/// A condition of the page's author that holds takes nothing away: a second
/// way to them, straight or through something hidden, is of the list that
/// goes on from them all the same, and the page stands with it empty. One
/// that does not hold empties the list too, since the page shows no author.
async fn takes_nothing_away_for_a_condition_that_holds(mut part: Part) -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one r:1))
        (assert (page:1 :s/by a:1)) (assert (a:1 :s/tag* "t")) (assert (a:1 :s/to* g:1))
        (assert (a:1 :s/name "ann"))"#;
    for (way, met) in [
        (&["(?r :s/by ?a)"][..], "(assert (r:1 :s/by a:1))"),
        (
            &["(?r :s/to* ?g)", "(?a :s/to* ?g)"],
            "(assert (r:1 :s/to* g:1))",
        ),
    ] {
        let read = ["(?p :s/title _)", "(?p :s/one ?r)", "(?p :s/by ?a)"];
        let body = [&read[..], way, &["(?a :s/tag* ?t)"]].concat();
        let met = format!("{facts} {met}");
        for (shows, room) in [("[:b ?r]", "<b>r:1</b>"), ("", "")] {
            let view = format!("(?view = [:main {shows} [:div ... (distinct [:p ?t])]])");
            let empty = format!("<main>{room}<div></div></main>");
            let drawn = format!("<main>{room}<div><p>t</p></div></main>");
            for (asks, holds) in [
                (&[][..], true),
                (&["(?a :s/name _)"], true),
                (&["(?a :s/tag* _)"], true),
                (&["(unless (?a :s/name \"bob\"))"], true),
                (&["(unless (?a :s/name \"ann\"))"], false),
                (&["(?a :s/block* _)"], false),
            ] {
                let body = [&body[..], asks, &[&view]].concat();
                part.finds_in(facts, &body, &empty).await?;
                let expected = if holds { &drawn } else { &empty };
                part.finds_in(&met, &body, expected).await?;
            }
        }
    }
    Ok(())
}

/// A list inside a list's row goes through the page's one room, and a second
/// way leads there from the page's author. It is the inner list's, so it
/// takes no message away, whether or not the page shows the author; and so
/// it is in the row of a channel.
#[dialog_common::test]
async fn it_takes_no_row_away_for_a_second_way_of_the_list_inside_it() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/by e:1))
        (assert (page:1 :s/one e:4)) (assert (e:1 :s/has* m:1)) (assert (e:2 :s/by e:1))"#;
    let read = [
        "(?a :s/has* ?m)",
        "(?p :s/one ?w)",
        "(?a :s/has* ?w)",
        "(?x :s/by ?w)",
        "(?p :s/by ?a)",
    ];
    let messages = "[:div ... (distinct [:p ?m [:div ... (distinct [:b ?x])]])]";
    let drawn = "<div><p>m:1<div></div></p></div>";
    for (shows, author) in [("", ""), ("[:i ?a]", "<i>e:1</i>")] {
        let view = format!("(?view = [:main {shows} {messages}])");
        let body = [&["(?p :s/title _)"], &read[..], &[&view]].concat();
        finds_in(facts, &body, &format!("<main>{author}{drawn}</main>")).await?;
        let view = format!("(?view = [:main ... (distinct [:p ?p {shows} {messages}])])");
        let body = [&["(?q :s/title _)", "(?q :s/to* ?p)"], &read[..], &[&view]].concat();
        let body = body
            .iter()
            .map(|premise| match premise.starts_with("(?view") {
                true => premise.to_string(),
                false => premise.replace("?p", "?c").replace("?q", "?p"),
            });
        let body: Vec<String> = body
            .map(|premise| premise.replace("[:p ?p", "[:p ?c"))
            .collect();
        let body: Vec<&str> = body.iter().map(String::as_str).collect();
        let facts = format!("{facts} (assert (page:1 :s/to* page:1))");
        let drawn = format!("<main><p>page:1{author}{drawn}</p></main>");
        finds_in(&facts, &body, &drawn).await?;
    }
    Ok(())
}

/// What a page asks of its author leads to the list alone: one whose author has
/// no name draws the list empty, whether it is of the author's tags or of their
/// messages. A list of what the name is asks for it alone.
async fn draws_an_empty_list_where_its_author_has_no_name(mut part: Part) -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/by a:1))
        (assert (a:1 :s/tag* "t")) (assert (a:1 :s/has* m:1))"#;
    let named = format!("{facts} (assert (a:1 :s/name \"ann\"))");
    let author = ["(?p :s/title _)", "(?p :s/by ?a)", "(?a :s/name ?n)"];
    for (many, list, row) in [
        (
            "(?a :s/tag* ?t)",
            "[:div ... (distinct [:p ?t])]",
            "<p>t</p>",
        ),
        (
            "(?a :s/has* ?m)",
            "[:div ... (distinct [:p ?m])]",
            "<p>m:1</p>",
        ),
    ] {
        let alone = format!("(?view = [:main {list}])");
        let body = [&author[..], &[many, &alone]].concat();
        part.finds_in(facts, &body, "<main><div></div></main>")
            .await?;
        let page = format!("<main><div>{row}</div></main>");
        part.finds_in(&named, &body, &page).await?;
        let beside = format!("(?view = [:main {list} [:div ... (distinct [:b ?n])]])");
        let page = format!("<main><div>{row}</div><div></div></main>");
        part.finds_in(facts, &[&author[..], &[many, &beside]].concat(), &page)
            .await?;
    }
    Ok(())
}

/// So it is for the page: it stands with an empty list where the thing its
/// room leads to is not the page's too, whether it shows the room, the
/// room's name or neither.
#[dialog_common::test]
async fn it_leaves_both_ways_from_a_page_to_what_its_list_goes_through_to_the_list() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one c:1))
        (assert (c:1 :s/name "general")) (assert (c:1 :s/has* a:1)) (assert (a:1 :s/has* m:1))"#;
    let theirs = [facts, "(assert (page:1 :s/has* a:1))"].concat();
    let ways = [
        "(?p :s/one ?c)",
        "(?c :s/has* ?a)",
        "(?p :s/has* ?a)",
        "(?a :s/has* ?m)",
    ];
    for (name, shown, text) in [
        ("(?p :s/title _)", "", ""),
        ("(?p :s/title _)", "?c", "c:1"),
        ("(?c :s/name ?n)", "?n", "general"),
    ] {
        let view = format!("(?view = [:main {shown} [:div ... (distinct [:p ?m])]])");
        let body = [&ways[..], &[name, &view]].concat();
        finds_in(facts, &body, &format!("<main>{text}<div></div></main>")).await?;
        let drawn = format!("<main>{text}<div><p>m:1</p></div></main>");
        finds_in(&theirs, &body, &drawn).await?;
    }
    Ok(())
}

/// A list whose own row neither shows the page's owner nor goes through it
/// asks nothing of an owner, whatever stands beside it and whatever a list
/// inside its rows asks: its rows stand, with nothing inside, on a page
/// without one.
async fn asks_nothing_of_a_row_that_only_a_list_inside_it_needs(mut part: Part) -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/has* e:2))
        (assert (page:1 :s/to* e:1)) (assert (e:1 :s/has* e:2)) (assert (e:3 :s/name "ann"))
        (assert (e:3 :s/has* e:4))"#;
    let owned = [
        facts,
        "(assert (page:1 :s/by e:3)) (assert (e:1 :s/by e:3))",
    ]
    .concat();
    let list = "[:div ... (distinct [:p ?r [:div ... (distinct [:b ?m])]])]";
    for (beside, none, one) in [
        (
            "[:div ... (distinct [:p ?n])]",
            "<div></div>",
            "<div><p>ann</p></div>",
        ),
        (
            "[:div ... (distinct [:p ?o])]",
            "<div></div>",
            "<div><p>e:3</p></div>",
        ),
        ("[:i (count ?n)]", "<i>0</i>", "<i>1</i>"),
        ("", "", ""),
    ] {
        let named: &[&str] = match (beside.contains("(count ?n)"), beside.contains("?n")) {
            (true, _) => &["(?o :s/name* ?n)"],
            (_, true) => &["(?o :s/name ?n)"],
            _ => &[],
        };
        let without = "<div><p>e:2<div></div></p></div>";
        let with = "<div><p>e:2<div><b>e:4</b></div></p></div>";
        // On the page, and in a row of it.
        let view = format!("(?view = [:main {beside} {list}])");
        let page = [
            "(?p :s/title _)",
            "(?p :s/has* ?r)",
            "(?p :s/by ?o)",
            "(?o :s/has* ?m)",
        ];
        let body = [&page[..], named, &[&view]].concat();
        part.finds_in(facts, &body, &format!("<main>{none}{without}</main>"))
            .await?;
        part.finds_in(&owned, &body, &format!("<main>{one}{with}</main>"))
            .await?;
        let view = format!("(?view = [:main ... (distinct [:p ?q {beside} {list}])])");
        let row = [
            "(?p :s/title _)",
            "(?p :s/to* ?q)",
            "(?q :s/has* ?r)",
            "(?q :s/by ?o)",
            "(?o :s/has* ?m)",
        ];
        let body = [&row[..], named, &[&view]].concat();
        let drawn = format!("<main><p>e:1{none}{without}</p></main>");
        part.finds_in(facts, &body, &drawn).await?;
        let drawn = format!("<main><p>e:1{one}{with}</p></main>");
        part.finds_in(&owned, &body, &drawn).await?;
    }
    Ok(())
}

/// A second way from the page to what it determines and lists go through is
/// asked by each of them, one or two, so the page stands with them empty. A
/// condition on what only a list inside goes through is that list's, also where
/// the page counts its rows.
async fn asks_each_list_every_way_to_what_the_page_determines(mut part: Part) -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one c:1))
        (assert (c:1 :s/by a:1)) (assert (a:1 :s/name "ann")) (assert (a:1 :s/by b:1))
        (assert (c:1 :s/has* m:1)) (assert (c:1 :s/to* t:1))"#;
    let owned = [facts, "(assert (c:1 :s/inside page:1))"].concat();
    let messages = "[:div ... (distinct [:p ?m])]";
    let topics = "[:div ... (distinct [:b ?t])]";
    let drawn = ["<div><p>m:1</p></div>", "<div><b>t:1</b></div>"];
    let premises = [
        "(?p :s/title _)",
        "(?p :s/one ?c)",
        "(?c :s/inside ?p)",
        "(?c :s/has* ?m)",
        "(?c :s/to* ?t)",
    ];
    let one = format!("(?view = [:main {messages}])");
    let two = format!("(?view = [:main {messages} {topics}])");
    for (count, view, empty, drawn) in [
        (4, &one, "<div></div>", drawn[0].to_string()),
        (5, &two, "<div></div><div></div>", drawn.concat()),
    ] {
        let body = [&premises[..count], &[view]].concat();
        let drawn = format!("<main>{drawn}</main>");
        part.finds_in(facts, &body, &format!("<main>{empty}</main>"))
            .await?;
        part.finds_in(&owned, &body, &drawn).await?;
    }
    // Nobody is above the owner of who owns the author the list shows.
    let own = [
        "(?p :s/title _)",
        "(?p :s/one ?c)",
        "(?c :s/by ?a)",
        "(?a :s/name ?n)",
        "(?a :s/by ?b)",
        "(?b :s/has* ?m)",
        "(?b :s/by _)",
        "(?m :s/tag* ?t)",
    ];
    let list = "[:div ... (distinct [:p ?n ... (distinct [:b ?t])])]";
    for (count, drawn) in [("", ""), ("[:i (count ?n)]", "<i>1</i>")] {
        let own = own.map(|premise| match (count, premise) {
            ("", _) => premise,
            (_, "(?a :s/name ?n)") => "(?a :s/name* ?n)",
            _ => premise,
        });
        let view = format!("(?view = [:main {count} {list}])");
        let drawn = format!("<main>{drawn}<div><p>ann</p></div></main>");
        part.finds_in(facts, &[&own[..], &[&view]].concat(), &drawn)
            .await?;
    }
    Ok(())
}

/// Two lists inside an author's row go through a message that no row shows,
/// one to its tags and one to its links. Neither asks for what the other
/// shows.
#[dialog_common::test]
async fn it_asks_of_a_hidden_thing_in_each_list_what_that_shows() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home"))
        (assert (page:1 :s/has* m:1)) (assert (m:1 :s/by a:1)) (assert (m:1 :s/to* t:1))"#;
    let tagged = r#"(assert (page:1 :s/has* m:2)) (assert (m:2 :s/by a:1))
        (assert (m:2 :s/to* t:2)) (assert (m:2 :s/tag* "x"))"#;
    let tagged = [facts, tagged].concat();
    let body = [
        "(?p :s/title _)",
        "(?p :s/has* ?m)",
        "(?m :s/by ?a)",
        "(?m :s/tag* ?g)",
        "(?m :s/to* ?t)",
        "(?view = [:main ... (distinct [:p ?a [:u ... (distinct [:b ?g])] [:u ... (distinct [:i ?t])]])])",
    ];
    finds_in(
        facts,
        &body,
        "<main><p>a:1<u></u><u><i>t:1</i></u></p></main>",
    )
    .await?;
    let drawn = "<main><p>a:1<u><b>x</b></u><u><i>t:1</i><i>t:2</i></u></p></main>";
    finds_in(&tagged, &body, drawn).await
}

/// An author stands once with all their messages, from however many
/// sections, and whatever stands beside: blocks of one of them, or a list of
/// their notes, of which the other has none.
#[dialog_common::test]
async fn it_draws_an_author_once_with_all_their_messages() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home"))
        (assert (page:1 :s/has* s:1)) (assert (page:1 :s/has* s:2))
        (assert (s:1 :s/has* m:1)) (assert (s:1 :s/has* m:2)) (assert (s:2 :s/has* m:3))
        (assert (m:1 :s/by w:1)) (assert (m:2 :s/by w:1)) (assert (m:3 :s/by w:1))
        (assert (w:1 :s/name "ann"))
        (assert (m:1 :s/tag* "x")) (assert (m:3 :s/tag* "y"))"#;
    let body = [
        "(?p :s/title _)",
        "(?p :s/has* ?s)",
        "(?s :s/has* ?m)",
        "(?m :s/by ?w)",
        "(?w :s/name ?n)",
    ];
    let all = "<ul><li>ann<p>m:1</p><p>m:2</p><p>m:3</p></li></ul>";
    let list = "[:ul ... (distinct [:li ?n ... (distinct [:p ?m])])]";
    let alone = format!("(?view = [:main {list}])");
    finds_in(
        facts,
        &[&body[..], &[&alone]].concat(),
        &format!("<main>{all}</main>"),
    )
    .await?;
    let beside = format!("(?view = [:main {list} [:ul ... (distinct [:b ?s])]])");
    let drawn = format!("<main>{all}<ul><b>s:1</b><b>s:2</b></ul></main>");
    finds_in(facts, &[&body[..], &[&beside]].concat(), &drawn).await?;
    let tags = "(?view = [:main ... (distinct [:li ?n ... (distinct [:p ?t])])])";
    let drawn = "<main><li>ann<p>x</p><p>y</p></li></main>";
    finds_in(
        facts,
        &[&body[..], &["(?m :s/tag* ?t)", tags]].concat(),
        drawn,
    )
    .await
}

/// What the page itself asks leaves the page out where it does not hold. Where
/// an `unless` ties it to what the list shows, it is the list's.
#[dialog_common::test]
async fn it_leaves_out_a_page_whose_own_condition_does_not_hold() -> Result<()> {
    let page = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/has* e:1))"#;
    let linked = format!("{page} (assert (page:1 :s/to* e:2))");
    for tie in ["", "(unless (?s :s/block* ?m))"] {
        let mut premises = vec!["(?p :s/title ?t)", "(?p :s/has* ?m)", "(?p :s/to* ?s)"];
        premises.extend(Some(tie).filter(|tie| !tie.is_empty()));
        premises.push("(?view = [:main [:b ?t] [:div ... (distinct [:p ?m])]])");
        let without = match tie {
            "" => "",
            _ => "<main><b>Home</b><div></div></main>",
        };
        finds_in(page, &premises, without).await?;
        let drawn = "<main><b>Home</b><div><p>e:1</p></div></main>";
        finds_in(&linked, &premises, drawn).await?;
    }
    Ok(())
}

/// The page's author has none of its tags for a name: a list of what they
/// have is empty, and the page stands. A second list beside it asks the same,
/// and takes nothing away, whatever the variables are called.
#[dialog_common::test]
async fn it_keeps_the_page_whatever_stands_beside_an_empty_list() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/by e:1))
        (assert (page:1 :s/tag* "x")) (assert (e:1 :s/name "y")) (assert (e:1 :s/has* e:2))
        (assert (e:2 :s/tag* "r"))"#;
    let one = "[:div ... (distinct [:p ?m])]";
    let two = "[:div ... (distinct [:p ?m])] [:div ... (distinct [:p ?z])]";
    for [author, tag] in [["a", "t"], ["t", "a"]] {
        for (lists, drawn) in [
            (one, "<main><div></div></main>"),
            (two, "<main><div></div><div></div></main>"),
        ] {
            let premises = [
                "(?p :s/title _)".to_string(),
                format!("(?p :s/by ?{author})"),
                format!("(?p :s/tag* ?{tag})"),
                format!("(?{author} :s/name ?{tag})"),
                format!("(?{author} :s/has* ?m)"),
                "(?m :s/tag* ?z)".to_string(),
                format!("(?view = [:main {lists}])"),
            ];
            let premises: Vec<&str> = premises.iter().map(String::as_str).collect();
            finds_in(facts, &premises, drawn).await?;
        }
    }
    Ok(())
}

/// Rows whose variables hang together through what a list inside or beside
/// uses: each program is the smallest that once drew a row too many, or one
/// too few, or was refused.
async fn keeps_what_a_list_ties_together_whatever_other_lists_use(mut part: Part) -> Result<()> {
    let cases: [(&str, &[&str], &str); 22] = [
        // What a row shows is tied together by a message alone, and by
        // nothing to the page.
        (
            r#"(assert (page:1 :s/title "Home")) (assert (e:1 :s/has* e:3)) (assert (e:3 :s/by e:4))
               (assert (e:4 :s/name "x")) (assert (e:3 :s/tag* "r")) (assert (e:6 :s/has* e:7))
               (assert (e:7 :s/by e:5)) (assert (e:5 :s/name "y"))"#,
            &[
                "(?p :s/title _)",
                "(?r :s/has* ?m)",
                "(?m :s/by ?a)",
                "(?a :s/name ?n)",
                "(?m :s/tag* ?t)",
                "(?view = [:main [:div ... (distinct [:p [:b ?r] [:b ?n] [:div ... (distinct [:p ?t])]])]])",
            ],
            "<main><div><p><b>e:1</b><b>x</b><div><p>r</p></div></p><p><b>e:6</b><b>y</b><div></div></p></div></main>",
        ),
        // Two lists beside each other go through one author.
        (
            r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one e:0)) (assert (e:0 :s/has* e:1))
               (assert (e:0 :s/has* e:2)) (assert (e:1 :s/name "in")) (assert (e:2 :s/name "out"))
               (assert (e:1 :s/by e:5)) (assert (e:2 :s/by e:6)) (assert (page:1 :s/has* e:5))
               (assert (e:5 :s/tag* "r"))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/one ?r)",
                "(?r :s/has* ?m)",
                "(?m :s/name ?x)",
                "(?m :s/by ?a)",
                "(?p :s/has* ?a)",
                "(?a :s/tag* ?t)",
                "(?view = [:main [:b ?r] [:div ... (distinct [:p ?x])] [:div ... (distinct [:p ?t])]])",
            ],
            "<main><b>e:0</b><div><p>in</p></div><div><p>r</p></div></main>",
        ),
        // The page determines what joins one list to what the other reads.
        (
            r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one e:0)) (assert (page:1 :s/by e:1))
               (assert (e:0 :s/log {"a" e:1})) (assert (e:0 :s/log {"b" e:3})) (assert (e:0 :s/has* e:2))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/one ?r)",
                "(?r :s/log {?k ?a})",
                "(?p :s/by ?a)",
                "(?r :s/has* ?m)",
                "(?view = [:main [:div ... (distinct [:p ?a])] [:div ... (distinct [:p ?m])]])",
            ],
            "<main><div><p>e:1</p></div><div><p>e:2</p></div></main>",
        ),
        // The same, and the log does not hold the page's author. The second
        // list asks that it does, as it would alone.
        (
            r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one e:0)) (assert (page:1 :s/by e:1))
               (assert (e:0 :s/log {"b" e:3})) (assert (e:0 :s/has* e:2))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/one ?r)",
                "(?r :s/log {?k ?a})",
                "(?p :s/by ?a)",
                "(?r :s/has* ?m)",
                "(?view = [:main [:div ... (distinct [:p ?a])] [:div ... (distinct [:p ?m])]])",
            ],
            "<main><div></div><div></div></main>",
        ),
        // Two ways to a row, one through what a list inside shows and one
        // through what the list inside that needs.
        (
            r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one e:0)) (assert (e:1 :s/by e:0))
               (assert (e:1 :s/log {"a" e:2})) (assert (e:2 :s/by e:3)) (assert (e:4 :s/by e:3))
               (assert (e:4 :s/has* e:0)) (assert (e:1 :s/has* e:5)) (assert (e:6 :s/log {"a" e:7}))
               (assert (e:7 :s/by e:8))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/one ?r)",
                "(?m :s/by ?r)",
                "(?m :s/log {?k ?a})",
                "(?a :s/by ?c)",
                "(?w :s/by ?c)",
                "(?m :s/has* ?x)",
                "(?w :s/has* ?r)",
                "(?view = [:main [:div ... (distinct [:p [:b ?a] [:div ... (distinct [:p [:b ?w] [:div ... (distinct [:p ?x])]])]])]])",
            ],
            "<main><div><p><b>e:2</b><div><p><b>e:4</b><div><p>e:5</p></div></p></div></p></div></main>",
        ),
        // The page determines what the list inside shows: a row without it
        // stands empty.
        (
            r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one e:0)) (assert (e:0 :s/has* e:2))
               (assert (e:0 :s/has* e:4)) (assert (e:3 :s/has* e:2)) (assert (e:0 :s/by e:3))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/one ?r)",
                "(?r :s/has* ?x)",
                "(?w :s/has* ?x)",
                "(?r :s/by ?w)",
                "(?view = [:main [:div ... (distinct [:p [:b ?x] [:div ... (distinct [:p ?w])]])]])",
            ],
            "<main><div><p><b>e:2</b><div><p>e:3</p></div></p><p><b>e:4</b><div></div></p></div></main>",
        ),
        // What hangs on a value that the list alone goes through is asked by the
        // list: the page's one author has no name.
        (
            r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/by e:1)) (assert (e:1 :s/tag* "r"))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?a :s/name _)",
                "(?a :s/tag* ?t)",
                "(?view = [:main [:div ... (distinct [:p ?t])]])",
            ],
            "<main><div></div></main>",
        ),
        // The page comes to a name by itself, and its list by the author who
        // has it too: what hangs on the author is the list's.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/name "n"))
               (assert (page:1 :s/by e:1))
               (assert (e:1 :s/name "n"))
               (assert (e:1 :s/one e:2))
               (assert (e:1 :s/tag* "r"))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?p :s/name ?n)",
                "(?a :s/name ?n)",
                "(?a :s/one ?o)",
                "(?o :s/tag* _)",
                "(?a :s/tag* ?t)",
                "(?view = [:main [:b ?n] [:div ... (distinct [:p ?t])]])",
            ],
            "<main><b>n</b><div></div></main>",
        ),
        // The same, and the condition is one step off instead of two.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/name "n"))
               (assert (page:1 :s/by e:1))
               (assert (e:1 :s/name "n"))
               (assert (e:1 :s/tag* "r"))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?p :s/name ?n)",
                "(?a :s/name ?n)",
                "(?a :s/one _)",
                "(?a :s/tag* ?t)",
                "(?view = [:main [:b ?n] [:div ... (distinct [:p ?t])]])",
            ],
            "<main><b>n</b><div></div></main>",
        ),
        // So it is where a row comes to that value itself.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/by e:3))
               (assert (page:1 :s/log {"a" e:1}))
               (assert (e:1 :s/by e:2))
               (assert (e:2 :s/by e:3))
               (assert (e:1 :s/tag* "g"))
               (assert (e:2 :s/tag* "r"))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?c)",
                "(?p :s/log {?k ?m})",
                "(?m :s/by ?a)",
                "(?a :s/by ?c)",
                "(?c :s/tag* _)",
                "(?a :s/tag* ?t)",
                "(?m :s/tag* ?g)",
                "(?view = [:main [:div ... (list [:p [:b ?g] [:div ... (distinct [:p ?t])]] :by ?k)]])",
            ],
            "<main><div><p><b>g</b><div></div></p></div></main>",
        ),
        // So it is where two lists come to it, each by what it checks.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/by e:1))
               (assert (page:1 :s/log {"a" e:2}))
               (assert (e:1 :s/by e:1))
               (assert (e:2 :s/by e:1))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?p :s/by ?b)",
                "(?a :s/by ?b)",
                "(?p :s/log {?k ?m})",
                "(?m :s/by ?a)",
                "(?b :s/tag* _)",
                "(?view = [:main [:div ... (distinct [:p ?k])] [:div ... (distinct [:p ?m])]])",
            ],
            "<main><div></div><div></div></main>",
        ),
        // And where a list inside a row comes to it on its way up.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/name "n"))
               (assert (page:1 :s/by e:1))
               (assert (e:1 :s/by e:2))
               (assert (e:3 :s/has* e:2))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?p :s/name ?n)",
                "(?a :s/by ?b)",
                "(?m :s/has* ?b)",
                "(?a :s/tag* _)",
                "(?view = [:main [:div ... (distinct [:p [:b ?n] [:div ... (distinct [:p ?m])]])]])",
            ],
            "<main><div><p><b>n</b><div></div></p></div></main>",
        ),
        // A list beside shows the one name of what this one shows: it asks for
        // the name all the same, as it does alone.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/by e:1))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?a :s/name ?n)",
                "(?view = [:main [:div ... (distinct [:p ?a])] [:div ... (distinct [:p ?n])]])",
            ],
            "<main><div></div><div></div></main>",
        ),
        // What hangs on a value that only the list inside goes through is not
        // asked of the row.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/by e:1))
               (assert (e:1 :s/by e:2))
               (assert (e:2 :s/name "n"))
               (assert (e:1 :s/tag* "g"))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?a :s/by ?b)",
                "(?b :s/name ?n)",
                "(?b :s/tag* ?n)",
                "(?a :s/tag* ?g)",
                "(?b :s/tag* _)",
                "(?view = [:main [:div ... (distinct [:p [:b ?g] [:div ... (distinct [:p ?n])]])]])",
            ],
            "<main><div><p><b>g</b><div></div></p></div></main>",
        ),
        // Nor is it of the page, `unless` too.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/by e:1))
               (assert (page:1 :s/name "n"))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?a :s/has* ?m)",
                "(?m :s/name ?n)",
                "(?p :s/name ?n)",
                "(unless (?p :s/has* ?a))",
                "(?a :s/tag* _)",
                "(?view = [:main [:div ... (distinct [:p ?n])]])",
            ],
            "<main><div></div></main>",
        ),
        // Two messages of one author are one way to them.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/by e:1))
               (assert (e:2 :s/by e:1))
               (assert (e:3 :s/by e:1))
               (assert (e:1 :s/tag* "r"))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?m :s/by ?a)",
                "(?m :s/by ?c)",
                "(?a :s/tag* ?t)",
                "(?c :s/tag* ?g)",
                "(?view = [:main [:div ... (distinct [:p [:b ?g] [:div ... (distinct [:p ?t])]])]])",
            ],
            "<main><div><p><b>r</b><div><p>r</p></div></p></div></main>",
        ),
        // Nor is a tag asked for the name of who has it, which a list beside
        // shows, or for what the list inside shows.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/by e:1))
               (assert (e:1 :s/tag* "g"))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?a :s/name ?n)",
                "(?a :s/tag* ?g)",
                "(?a :s/one ?b)",
                "(?view = [:main [:div ... (distinct [:p [:b ?g] [:div ... (distinct [:p ?a ?b])]])] [:div ... (distinct [:p ?n])]])",
            ],
            "<main><div><p><b>g</b><div></div></p></div><div></div></main>",
        ),
        // Two ways to a name, and a list inside goes through the author, who is
        // one: the row leaves that way to the list, as it would one of many.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/name "n"))
               (assert (page:1 :s/by e:1))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/by ?a)",
                "(?p :s/name ?n)",
                "(?a :s/name ?n)",
                "(?a :s/tag* ?t)",
                "(?view = [:main [:div ... (distinct [:p [:b ?n] [:div ... (distinct [:p ?t])]])]])",
            ],
            "<main><div><p><b>n</b><div></div></p></div></main>",
        ),
        // Two ways to a row, one of them an entry whose key a list inside shows:
        // the one that names both ends is the row's, and the other the list's
        // that shows who kept a message.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/by e:9))
               (assert (page:1 :s/log {"a" e:1}))
               (assert (page:1 :s/log {"b" e:2}))
               (assert (e:5 :s/by e:9))
               (assert (e:5 :s/has* e:1))
               (assert (e:5 :s/has* e:3))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/log {?k ?m})",
                "(?p :s/by ?a)",
                "(?x :s/by ?a)",
                "(?x :s/has* ?m)",
                "(?view = [:main [:div ... (distinct [:p [:b ?m] [:div ... (distinct [:p ?k])] [:div ... (distinct [:p ?x])]])]])",
            ],
            "<main><div><p><b>e:1</b><div><p>a</p></div><div><p>e:5</p></div></p><p><b>e:2</b><div><p>b</p></div><div></div></p></div></main>",
        ),
        // The list inside is of the entry's key and the row stands without it.
        // What the list inside that needs changes nothing of the row.
        (
            r#"(assert (page:1 :s/title "Home"))
               (assert (page:1 :s/by e:9))
               (assert (page:1 :s/log {"a" e:1}))
               (assert (page:1 :s/log {"b" e:2}))
               (assert (e:1 :s/by e:9))
               (assert (e:3 :s/by e:9))
               (assert (e:9 :s/tag* "r"))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/log {?k ?m})",
                "(?m :s/by ?a)",
                "(?p :s/by ?a)",
                "(?a :s/tag* ?t)",
                "(?view = [:main [:div ... (distinct [:p [:b ?m] [:div ... (list [:i ?k [:div ... (distinct [:p ?t])]] :by ?k)]])]])",
            ],
            "<main><div><p><b>e:1</b><div><i>a<div><p>r</p></div></i></div></p><p><b>e:3</b><div></div></p><p><b>page:1</b><div></div></p></div></main>",
        ),
        // A row stands though its list is empty,
        (
            r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one e:0)) (assert (e:0 :s/has* e:1))
               (assert (e:1 :s/has* e:2)) (assert (e:1 :s/has* e:4)) (assert (e:3 :s/has* e:2))
               (assert (e:0 :s/by e:3))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/one ?r)",
                "(?r :s/has* ?m)",
                "(?m :s/has* ?x)",
                "(?w :s/has* ?x)",
                "(?r :s/by ?w)",
                "(?view = [:main [:div ... (distinct [:p [:b ?x] [:div ... (distinct [:p ?w])]])]])",
            ],
            "<main><div><p><b>e:2</b><div><p>e:3</p></div></p><p><b>e:4</b><div></div></p></div></main>",
        ),
        // and with a list inside that one, which needs the other way to the
        // row.
        (
            r#"(assert (page:1 :s/title "Home")) (assert (page:1 :s/one e:0)) (assert (e:0 :s/has* e:1))
               (assert (e:1 :s/has* e:2)) (assert (e:1 :s/has* e:4)) (assert (e:3 :s/has* e:2))
               (assert (e:0 :s/by e:3))"#,
            &[
                "(?p :s/title _)",
                "(?p :s/one ?r)",
                "(?r :s/has* ?m)",
                "(?m :s/has* ?x)",
                "(?w :s/has* ?x)",
                "(?r :s/by ?w)",
                "(?m :s/has* ?y)",
                "(?view = [:main [:div ... (distinct [:p [:b ?x] [:div ... (distinct [:p [:b ?w] [:div ... (distinct [:p ?y])]])]])]])",
            ],
            "<main><div><p><b>e:2</b><div><p><b>e:3</b><div><p>e:2</p><p>e:4</p></div></p></div></p><p><b>e:4</b><div></div></p></div></main>",
        ),
    ];
    let mut wrong = Vec::new();
    for (at, (facts, body, drawn)) in cases.into_iter().enumerate() {
        if let Err(why) = part.finds_in(facts, body, drawn).await {
            wrong.push(format!("{at}: {why}"));
        }
    }
    anyhow::ensure!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A list holds only what every premise on its way allows, where a keyed
/// list beside it or inside it reads a variable on that way.
#[dialog_common::test]
async fn it_asks_all_of_a_way_that_a_keyed_list_names_a_part_of() -> Result<()> {
    finds_in(
        r#"
    (assert (page:1 :s/title "Home"))
    (assert (page:1 :s/by e:1))
    (assert (e:1 :s/by e:2))
    (assert (page:1 :s/has* e:3))
    (assert (e:4 :s/by e:3))"#,
        &[
            "(?p :s/title _)",
            "(?p :s/by ?b)",
            "(?b :s/by ?c)",
            "(?p :s/has* ?c)",
            "(?d :s/by ?c)",
            "(?p :s/log {?k ?b})",
            "(?view = [:main [:div ... (list [:li ?k] :by ?k)] [:div ... (distinct [:p {:of ?d}])]])",
        ],
        "<main><div></div><div></div></main>",
    )
    .await?;
    // Inside the row, the entries hold what the page determines, so that is
    // asked of them: the row stands, and its list is empty.
    finds_in(
        r#"
    (assert (page:1 :s/title "Home"))
    (assert (page:1 :s/one e:0))
    (assert (e:0 :s/has* e:1))
    (assert (e:0 :s/by e:2))
    (assert (e:1 :s/by e:3))"#,
        &[
            "(?p :s/title _)",
            "(?p :s/one ?r)",
            "(?r :s/has* ?x)",
            "(?r :s/by ?m)",
            "(?m :s/has* ?n)",
            "(?x :s/by ?n)",
            "(?x :s/log {?k ?m})",
            "(?view = [:main {:of ?r} [:div ... (distinct [:p {:of ?x} [:div ... (list [:li ?k] :by ?k)]])]])",
        ],
        r#"<main of="e:0"><div><p of="e:1"><div></div></p></div></main>"#,
    )
    .await
}

/// A premise that ties a list to what the page determines is of each list
/// it says something about: a list of the owner beside the messages does
/// not take it from them. So with `unless`.
#[dialog_common::test]
async fn it_keeps_a_list_to_what_the_page_determines_whatever_stands_beside() -> Result<()> {
    for (tie, list) in [
        ("(?m :s/by ?o)", "<div><p>one</p><p>two</p></div>"),
        (
            "(unless (?m :s/block* ?o))",
            "<div><p>one</p><p>two</p></div>",
        ),
    ] {
        for (beside, drawn) in [
            ("", ""),
            (
                "[:div ... (distinct [:p {:of ?o}])]",
                r#"<div><p of="a:1"></p></div>"#,
            ),
        ] {
            finds_in(
                OWNED,
                &[
                    "(?p :s/title _)",
                    "(?p :s/by ?o)",
                    "(?p :s/to* ?m)",
                    "(?m :s/name ?x)",
                    tie,
                    &format!("(?view = [:main [:div ... (distinct [:p ?x])] {beside}])"),
                ],
                &format!("<main>{list}{drawn}</main>"),
            )
            .await?;
        }
    }
    Ok(())
}

/// A keyed spread stands in the order of the key it names, also where its
/// rows are entries of what that key's entry holds.
#[dialog_common::test]
async fn it_orders_entries_of_entries_by_the_key_the_spread_names() -> Result<()> {
    finds(
        &[
            "(?p :s/title _)",
            "(?p :s/log {?k ?r})",
            "(?r :s/log {?j ?m})",
            "(?view = [:main [:div ... (list [:li {:of ?m}] :by ?k)]])",
        ],
        r#"<main><div><li of="e:1"></li><li of="e:2"></li></div></main>"#,
    )
    .await
}

/// A condition that names what no row shows, and what the page determines,
/// is read where the rest of it is: by the list inside one of two, though
/// only the other goes through that.
#[dialog_common::test]
async fn it_reads_a_condition_of_what_the_page_determines_in_a_list() -> Result<()> {
    finds(
        &[
            "(?p :s/title _)",
            "(?p :s/one ?c)",
            "(?i :s/inside ?m)",
            "(?m :s/by ?a)",
            "(?c :s/has* ?q)",
            "(unless (?c :s/block* ?m))",
            "(?view = [:main [:div ... (distinct [:p {:of ?q}])] [:div ... (distinct [:p {:of ?i}])]])",
        ],
        r#"<main><div><p of="e:1"></p><p of="e:2"></p></div><div></div></main>"#,
    )
    .await?;
    finds(
        &[
            "(?p :s/title _)",
            "(?p :s/one ?c)",
            "(?p :s/has* ?m)",
            "(?m :s/by ?a)",
            "(?c :s/has* ?q)",
            "(unless (?c :s/block* ?a))",
            "(?view = [:main [:div ... (distinct [:p {:of ?q}])] \
              [:div ... (distinct [:p {:of ?m} ... (distinct [:p {:of ?a}])])]])",
        ],
        r#"<main><div><p of="e:1"></p><p of="e:2"></p></div><div><p of="e:1"><p of="e:3"></p></p><p of="e:2"><p of="e:3"></p></p></div></main>"#,
    )
    .await
}

/// Things under their tags, which nothing above leads to; a row of an entry
/// whose collection a list inside it reads too; and a set that two keyed
/// collections lead to, which promises no order and needs none.
#[dialog_common::test]
async fn it_draws_rows_found_in_ways_no_row_shows() -> Result<()> {
    finds(
        &[
            "(?a :s/tag* ?t)",
            "(?a :s/name ?n)",
            "(?p :s/title _)",
            "(?view = [:main ... (distinct [:p ?t ... (distinct [:b ?n])])])",
        ],
        "<main><p>b<b>n3</b></p><p>r<b>n1</b></p></main>",
    )
    .await?;
    finds(
        &[
            "(?p :s/title _)",
            "(?r :s/has* ?q)",
            "(?r :s/log {?k ?m})",
            "(?m :s/name ?x)",
            "(?r :s/name ?n)",
            "(?view = [:main ... (list [:li {:of ?q} ?x ... (distinct [:p ?n])] :by ?k)])",
        ],
        r#"<main><li of="e:1">n1<p>n0</p></li><li of="e:2">n1<p>n0</p></li><li of="e:1">n2<p>n0</p></li><li of="e:2">n2<p>n0</p></li></main>"#,
    )
    .await?;
    for (title, heading) in [("?h", "Home"), ("_", "")] {
        let shown = if title == "_" { "" } else { title };
        finds(
            &[
                &format!("(?p :s/title {title})"),
                "(?p :s/log {?j ?m})",
                "(?m :s/log {?k ?q})",
                "(?q :s/name ?x)",
                &format!("(?view = [:main {shown} ... (distinct [:p ?x])])"),
            ],
            &format!("<main>{heading}<p>n1</p><p>n2</p></main>"),
        )
        .await?;
    }
    Ok(())
}

/// What two collections hold under one key is one row, in its order.
#[dialog_common::test]
async fn it_spreads_two_collections_under_one_key() -> Result<()> {
    draws(
        &[
            "(?p :s/one ?c)",
            "(?c :s/log {?k ?m})",
            "(?c :s/label {?k ?l})",
            "(?m :s/name ?x)",
            "(?view = [:ul {:of ?c} ... (list [:li ?l ?x] :by ?k)])",
        ],
        "<ul of=\"c:1\"><li>firsttwo</li><li>secondone</li></ul>",
    )
    .await
}

/// A set draws each item once, however many ways lead to it, whether or
/// not the row shows the item's entity or the page its title.
#[dialog_common::test]
async fn it_draws_an_item_found_twice_once() -> Result<()> {
    for (title, home) in [("?h", "Home"), ("_", "")] {
        for (of, drawn) in [
            ("", ["", ""]),
            ("{:of ?i} ", [" of=\"m:1\"", " of=\"m:2\""]),
        ] {
            let shown = if title == "_" { "" } else { title };
            draws(
                &[
                    &format!("(?p :s/title {title})"),
                    "(?p :s/tag* ?t)",
                    "(?i :s/tag* ?t)",
                    "(?i :s/name ?x)",
                    &format!("(?view = [:div {shown} [:section ... (distinct [:p {of}?x])]])"),
                ],
                &format!(
                    "<div>{home}<section><p{}>one</p><p{}>two</p></section></div>",
                    drawn[0], drawn[1]
                ),
            )
            .await?;
        }
    }
    Ok(())
}

/// A row of a keyed spread ordered by a value its entity holds is one of
/// the entity, and spreads what that holds.
#[dialog_common::test]
async fn it_spreads_inside_a_row_ordered_by_a_value() -> Result<()> {
    draws(
        &[
            "(?p :s/one ?c)",
            "(?c :s/has* ?m)",
            "(?m :s/at ?at)",
            "(?m :s/tag* ?t)",
            "(?view = [:ul {:of ?c} ... (list [:li {:of ?m} ... (distinct [:p ?t])] :by ?at)])",
        ],
        "<ul of=\"c:1\"><li of=\"m:1\"><p>blue</p><p>red</p></li>\
         <li of=\"m:2\"><p>red</p></li></ul>",
    )
    .await
}

/// A row of an entry whose value is the key that a list inside it is of is
/// one of the entry's key, and the list inside it holds what is under that.
#[dialog_common::test]
async fn it_draws_a_table_whose_rows_name_the_key_of_their_cells() -> Result<()> {
    draws(
        &[
            "(?p :s/one ?d)",
            "(?d :s/label {?r ?x})",
            "(?d :s/log {?r ?m})",
            "(?m :s/tag* ?t)",
            "(?view = [:div {:of ?d} ... (list [:p ?x ... (distinct [:b ?t])] :by ?r)])",
        ],
        "<div of=\"c:1\"><p>first<b>red</b></p><p>second<b>blue</b><b>red</b></p></div>",
    )
    .await?;
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    write(&mut notebook, HELD).await?;
    write(
        &mut notebook,
        r#"(assert (page:1 :s/label {"r1" "a"}))
           (assert (page:1 :s/label {"r2" "b"}))
           (assert (page:1 :s/label {"r3" "none"}))"#,
    )
    .await?;
    let body = [
        "(?p :s/label {?r ?k})",
        "(?p :s/one ?c)",
        "(?c :s/log {?k ?m})",
        "(?m :s/name ?x)",
        "(?view = [:table {:of ?c} ... (list [:tr ... (list [:td ?x] :by ?k)] :by ?r)])",
    ];
    let mut page = model::page(&notebook, &body.map(str::to_string))
        .map_err(|why| anyhow::anyhow!("{why}"))?;
    page.step(&notebook).await?;
    assert_eq!(
        page.html(),
        "<table of=\"c:1\"><tr><td>two</td></tr><tr><td>one</td></tr><tr></tr></table>"
    );
    Ok(())
}

/// Showing its entity in a row of a set changes no row, nor does how far
/// what a set inside it shows is from it, and a row with nothing inside is
/// drawn (#1393).
#[dialog_common::test]
async fn it_draws_a_row_of_a_set_once_with_the_set_inside_it() -> Result<()> {
    for (of, drawn) in [
        ("", ["", ""]),
        ("{:of ?c} ", [" of=\"c:1\"", " of=\"c:2\""]),
    ] {
        draws(
            &[
                "(?p :s/title _)",
                "(?p :s/has* ?c)",
                "(?c :s/name ?n)",
                "(?c :s/has* ?m)",
                "(?m :s/by ?a)",
                "(?a :s/name ?x)",
                &format!(
                    "(?view = [:main ... (distinct [:p {of}?n [:div ... (distinct [:p ?x])]])])"
                ),
            ],
            &format!(
                "<main><p{}>C<div><p>C</p><p>D</p></div></p><p{}>D<div></div></p></main>",
                drawn[0], drawn[1]
            ),
        )
        .await?;
    }
    Ok(())
}

/// A row that shows an author, with the tags of their messages inside it,
/// stands once: what tells rows apart is what they show.
#[dialog_common::test]
async fn it_draws_a_row_once_however_many_ways_a_set_inside_it_goes() -> Result<()> {
    finds(
        &[
            "(?p :s/title _)",
            "(?p :s/has* ?m)",
            "(?m :s/by ?a)",
            "(?a :s/name ?n)",
            "(?m :s/tag* ?t)",
            "(?view = [:main ... (distinct [:p ?n [:div ... (distinct [:b ?t])]])])",
        ],
        "<main><p>n3<div><b>r</b></div></p></main>",
    )
    .await
}

/// A count beside a list is how many rows the list has, also where two
/// ways lead to one of them.
#[dialog_common::test]
async fn it_counts_an_item_that_two_ways_lead_to_once() -> Result<()> {
    for relation in [":s/by", ":s/to*"] {
        finds(
            &[
                "(?p :s/title _)",
                "(?p :s/has* ?m)",
                &format!("(?m {relation} ?a)"),
                "(?view = [:main [:s (count ?a)] ... (distinct [:p {:of ?a}])])",
            ],
            r#"<main><s>1</s><p of="e:3"></p></main>"#,
        )
        .await?;
    }
    Ok(())
}

/// Two lists of what nothing above them leads to, one of things and one of
/// their authors: each is found by all that the premises ask of it. Under
/// something that leads to the things, the authors are found through them.
#[dialog_common::test]
async fn it_draws_two_lists_that_nothing_leads_to() -> Result<()> {
    let view = "(?view = [:main [:div ... (distinct [:p {:of ?m}])] [:div ... (distinct [:p {:of ?a} ?n])]])";
    let loose = [
        "(?p :s/title _)",
        "(?m :s/tag* _)",
        "(?m :s/by ?a)",
        "(?a :s/name ?n)",
        view,
    ];
    let drawn = r#"<main><div><p of="e:1"></p></div><div><p of="e:3">n3</p></div></main>"#;
    finds(&loose, drawn).await?;
    finds(
        &[
            "(?p :s/title _)",
            "(?p :s/has* ?m)",
            "(?m :s/by ?a)",
            "(?a :s/name ?n)",
            view,
        ],
        r#"<main><div><p of="e:1"></p><p of="e:2"></p></div><div><p of="e:3">n3</p></div></main>"#,
    )
    .await
}

/// Views that a review of #1450 found refused or drawn otherwise, each with
/// what it was found under: every one is drawn, and the same in whatever
/// order its premises stand.
#[dialog_common::test]
async fn it_draws_the_reviewed_views_in_any_order() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    write(&mut notebook, HELD).await?;
    let mut rng = model::Rng::new(1);
    for line in include_str!("support/reviewed.txt").lines() {
        let mut body: Vec<String> = line.split('\t').map(str::to_string).collect();
        let name = body.remove(0);
        let mut drawn: Option<String> = None;
        for _ in 0..4 {
            let mut page = model::page(&notebook, &body)
                .map_err(|why| anyhow::anyhow!("{name}: {why}: {}", body.join(" ")))?;
            page.step(&notebook).await?;
            let html = model::canon(&page.html());
            let first = drawn.get_or_insert_with(|| html.clone());
            assert_eq!(*first, html, "{name}: {}", body.join(" "));
            body = rng.shuffled(&body);
        }
    }
    Ok(())
}

/// Random views draw the rows the facts give, whatever their rows show and
/// in whatever order their premises stand, and stay so while the facts
/// change.
#[dialog_common::test]
async fn it_draws_the_rows_the_facts_give() -> Result<()> {
    for seed in [16, 46, 50] {
        let outcome = model::compare(seed, 6, 3, 4).await?;
        assert!(outcome.wrong.is_empty(), "{}", outcome.wrong.join("\n"));
        assert!(outcome.refused.is_empty(), "{}", outcome.refused.join("\n"));
    }
    Ok(())
}

/// The same over many more, to run by hand after a change to how a view's
/// premises are given out: `--ignored --nocapture`.
#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
#[ignore = "takes minutes"]
async fn it_draws_the_rows_the_facts_give_of_many_views() -> Result<()> {
    let (mut right, mut wrong, mut refused) = (0, Vec::new(), Vec::new());
    for seed in 0..60 {
        let outcome = model::compare(seed, 12, 4, 4).await?;
        right += outcome.right;
        wrong.extend(outcome.wrong);
        refused.extend(outcome.refused);
    }
    println!("{}\n{}", wrong.join("\n"), refused.join("\n"));
    println!(
        "{right} right, {} wrong, {} refused",
        wrong.len(),
        refused.len()
    );
    assert!(wrong.is_empty() && refused.is_empty());
    Ok(())
}

/// A program that never saw a random view draws it from the rule the branch
/// holds: what it makes of that rule is the same rule again.
/// One that shows the same list twice is answered whole so far (#2840), as
/// page 10 of seed 901 does.
async fn brought_back(seeds: std::ops::Range<u64>) -> Result<()> {
    let mut left = Vec::new();
    for seed in seeds {
        let mut rng = model::Rng::new(seed);
        let mut notebook = Notebook::open().await?;
        write(&mut notebook, model::DOC).await?;
        for nth in 0..12 {
            let body = model::View::random(&mut rng).body().join(" ");
            let claim = format!("(concept :s/v{nth} :the xyz.s/v{nth} :as {{:html any}})");
            let view = format!("{claim} (view/html (?p :s/v{nth} ?view) {body})");
            write(&mut notebook, &view).await?;
            let select = format!(
                "{} {claim} (select (?p :s/v{nth} {{:html ?view}}))",
                model::DOC
            );
            let reader = analyzer()?;
            let (branch, operator) = (&notebook.branch, &notebook.operator);
            let checked = dialog_notation::check(&reader, branch, &select, operator).await?;
            let drawn = checked
                .steps()
                .iter()
                .any(|step| matches!(step, Step::Subscribed(_)));
            let said = checked
                .diagnostics()
                .iter()
                .map(|said| said.message.as_str());
            let said: Vec<&str> = said.collect();
            if !drawn || !said.is_empty() {
                left.push(format!("{seed}/{nth}: {}\n  {body}", said.join("; ")));
            }
        }
    }
    assert!(
        left.is_empty(),
        "{} not drawn: {}",
        left.len(),
        left.join("\n")
    );
    Ok(())
}

#[dialog_common::test]
async fn it_draws_random_views_another_program_stored() -> Result<()> {
    brought_back(902..905).await
}

/// The same over many more, to run by hand after a change to how a rule is
/// stored or read back: `--ignored --nocapture`.
#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
#[ignore = "takes minutes"]
async fn it_draws_many_random_views_another_program_stored() -> Result<()> {
    brought_back(0..60).await
}

/// A list beside another one that asks something more of what both are led to
/// by: that one is empty, and this one has its rows.
#[dialog_common::test]
async fn it_keeps_a_list_beside_an_empty_one_of_the_same_thing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    let facts = r#"(assert (page:1 :s/title "T")) (assert (page:1 :s/one e:0))
        (assert (e:1 :s/inside e:0)) (assert (e:1 :s/by e:2)) (assert (e:2 :s/name "x"))
        (assert (e:2 :s/log {"d" e:3}))"#;
    write(&mut notebook, facts).await?;
    let view = r#"(view/html (?p :s/view ?view)
        (?p :s/title _) (?p :s/one ?c) (?row :s/inside ?c) (?row :s/by ?of) (?of :s/name ?n)
        (?of :s/log {?k _})
        (?c :s/to* ?z) (?z :s/by ?of) (?z :s/has* ?w)
        (?view = [:main ... (distinct [:p {:via ?row} [:b ?n]
          [:ul ... (distinct [:li ?k])] [:ol ... (distinct [:li {:of ?w}])]])]))"#;
    let documents = [model::DOC, view];
    let ask = "(select (page:1 :s/view {:html ?view}))";
    let mut page = Page::new(&notebook, &documents, ask)?;
    page.step(&notebook).await?;
    let drawn = |second: &str| {
        format!(r#"<main><p via="e:1"><b>x</b><ul><li>d</li></ul><ol>{second}</ol></p></main>"#)
    };
    assert_eq!(page.html(), drawn(""));
    let more = "(assert (e:0 :s/to* e:4)) (assert (e:4 :s/by e:2)) (assert (e:4 :s/has* e:5))";
    write(&mut notebook, more).await?;
    page.step(&notebook).await?;
    assert_eq!(page.html(), drawn(r#"<li of="e:5"></li>"#));
    Ok(())
}

/// Two lists of one entry each ask of it what the other needs, whether their
/// rows show the entry or no more than its key.
#[dialog_common::test]
async fn it_asks_the_same_of_an_entry_shown_by_its_key_alone() -> Result<()> {
    let facts = r#"(assert (page:1 :s/title "T")) (assert (page:1 :s/one e:0))
        (assert (e:0 :s/log {"b" e:1})) (assert (e:1 :s/log {"c" e:2})) (assert (e:1 :s/has* e:3))"#;
    for (shows, is) in [("{:at ?k}", r#"at="b""#), ("{:of ?row}", r#"of="e:1""#)] {
        let mut notebook = Notebook::open().await?;
        write(&mut notebook, model::DOC).await?;
        write(&mut notebook, facts).await?;
        let view = format!(
            r#"(view/html (?p :s/view ?view)
                (?p :s/title _) (?p :s/one ?c) (?c :s/log {{?k ?row}})
                (?row :s/log {{?in ?a}}) (?row :s/has* ?b) (?b :s/name ?n)
                (?view = [:main
                  [:div ... (distinct [:p {shows} [:ul ... (list [:li {{:of ?a}}] :by ?in)]])]
                  [:div ... (distinct [:p {shows} [:ol ... (distinct [:li ?n])]])]]))"#
        );
        let documents = [model::DOC, &view];
        let ask = "(select (page:1 :s/view {:html ?view}))";
        let mut page = Page::new(&notebook, &documents, ask)?;
        page.step(&notebook).await?;
        let second = format!("<div><p {is}><ol></ol></p></div>");
        assert_eq!(page.html(), format!("<main><div></div>{second}</main>"));
        write(&mut notebook, r#"(assert (e:3 :s/name "x"))"#).await?;
        page.step(&notebook).await?;
        let first = format!(r#"<div><p {is}><ul><li of="e:2"></li></ul></p></div>"#);
        let second = format!("<div><p {is}><ol><li>x</li></ol></p></div>");
        assert_eq!(page.html(), format!("<main>{first}{second}</main>"));
    }
    Ok(())
}

/// So it does inside a row of its own, whose key says which collection the entry
/// is of.
#[dialog_common::test]
async fn it_asks_the_same_of_an_entry_at_its_key_inside_another_entry() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    let facts = r#"(assert (page:1 :s/title "T")) (assert (page:1 :s/one e:0))
        (assert (e:0 :s/log {"b" e:1})) (assert (e:1 :s/log {"c" e:2}))"#;
    write(&mut notebook, facts).await?;
    let view = r#"(view/html (?p :s/view ?view)
        (?p :s/title _) (?p :s/one ?c) (?c :s/log {?k ?row})
        (?row :s/log {?in ?a}) (?a :s/log {?deep ?b})
        (?view = [:main ... (list [:section
          [:div ... (distinct [:p {:at ?in} [:ul ... (list [:li] :by ?deep)]])]
          [:div ... (distinct [:p {:at ?in}])]] :by ?k)]))"#;
    let documents = [model::DOC, view];
    let ask = "(select (page:1 :s/view {:html ?view}))";
    let mut page = Page::new(&notebook, &documents, ask)?;
    page.step(&notebook).await?;
    let first = r#"<div><p at="c"><ul></ul></p></div>"#;
    assert_eq!(
        page.html(),
        format!("<main><section>{first}<div></div></section></main>")
    );
    write(&mut notebook, r#"(assert (e:2 :s/log {"d" e:3}))"#).await?;
    page.step(&notebook).await?;
    let first = r#"<div><p at="c"><ul><li></li></ul></p></div>"#;
    let second = r#"<div><p at="c"></p></div>"#;
    assert_eq!(
        page.html(),
        format!("<main><section>{first}{second}</section></main>")
    );
    Ok(())
}

/// Two lists that go through one thing neither shows: the first has a row
/// though the second is empty, also where a list inside its rows holds entries
/// of that thing.
#[dialog_common::test]
async fn it_keeps_a_list_beside_an_empty_one_of_the_same_hidden_thing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    let facts = r#"(assert (page:1 :s/title "T")) (assert (page:1 :s/has* e:1))
        (assert (e:1 :s/by e:2))"#;
    write(&mut notebook, facts).await?;
    let view = r#"(view/html (?p :s/view ?view)
        (?p :s/title _) (?p :s/has* ?a) (?a :s/by ?by)
        (?a :s/log {?k ?b}) (?b :s/name ?n) (?a :s/log {?at ?c})
        (?view = [:main
          [:div ... (distinct [:p {:of ?by} [:ul ... (list [:li ?n] :by ?k)]])]
          [:ol ... (list [:li {:of ?c}] :by ?at)]]))"#;
    let documents = [model::DOC, view];
    let ask = "(select (page:1 :s/view {:html ?view}))";
    let mut page = Page::new(&notebook, &documents, ask)?;
    page.step(&notebook).await?;
    assert_eq!(
        page.html(),
        r#"<main><div><p of="e:2"><ul></ul></p></div><ol></ol></main>"#
    );
    write(&mut notebook, r#"(assert (e:1 :s/log {"b" e:3}))"#).await?;
    page.step(&notebook).await?;
    assert_eq!(
        page.html(),
        r#"<main><div><p of="e:2"><ul></ul></p></div><ol></ol></main>"#
    );
    write(&mut notebook, r#"(assert (e:3 :s/name "x"))"#).await?;
    page.step(&notebook).await?;
    assert_eq!(
        page.html(),
        r#"<main><div><p of="e:2"><ul><li>x</li></ul></p></div><ol><li of="e:3"></li></ol></main>"#
    );
    Ok(())
}

/// What is said of a thing that no row of a list shows holds for that list too,
/// where another list shows the thing.
#[dialog_common::test]
async fn it_asks_of_a_hidden_thing_what_another_list_shows_of_it() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    let facts = r#"(assert (page:1 :s/title "T")) (assert (e:1 :s/inside page:1))
        (assert (e:1 :s/by e:2)) (assert (e:1 :s/name "a"))"#;
    write(&mut notebook, facts).await?;
    let view = r#"(view/html (?p :s/view ?view)
        (?p :s/title _) (?a :s/inside ?p) (unless (?a :s/name _)) (?a :s/by ?by)
        (?view = [:main [:ul ... (distinct [:li {:of ?by}])] [:ol ... (distinct [:li {:of ?a}])]]))"#;
    let documents = [model::DOC, view];
    let mut page = Page::new(
        &notebook,
        &documents,
        "(select (page:1 :s/view {:html ?view}))",
    )?;
    page.step(&notebook).await?;
    assert_eq!(page.html(), "<main><ul></ul><ol></ol></main>");
    write(&mut notebook, r#"(retract (e:1 :s/name "a"))"#).await?;
    page.step(&notebook).await?;
    let drawn = r#"<main><ul><li of="e:2"></li></ul><ol><li of="e:1"></li></ol></main>"#;
    assert_eq!(page.html(), drawn);
    Ok(())
}

/// Rows at one key stand by what they are of, not by whose entries they are,
/// which the page doesn't show. Each entry of each collection is one.
#[dialog_common::test]
async fn it_stands_the_entries_at_one_key_by_what_they_hold() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    write(&mut notebook, model::DOC).await?;
    let facts = r#"(assert (page:1 :s/title "T"))
        (assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:2))
        (assert (e:1 :s/by e:0)) (assert (e:2 :s/by e:0))
        (assert (e:1 :s/log {"b" e:5})) (assert (e:2 :s/log {"b" e:4}))
        (assert (e:1 :s/log {"c" e:4})) (assert (e:2 :s/log {"c" e:4}))"#;
    write(&mut notebook, facts).await?;
    let view = r#"(view/html (?p :s/view ?view)
        (?p :s/title _) (?p :s/has* ?a) (?a :s/by ?by) (?a :s/log {?k ?w})
        (?view = [:main ... (distinct [:ul {:of ?by} ... (list [:li {:of ?w}] :by ?k)])]))"#;
    let documents = [model::DOC, view];
    let mut page = Page::new(
        &notebook,
        &documents,
        "(select (page:1 :s/view {:html ?view}))",
    )?;
    page.step(&notebook).await?;
    let rows: String = ["e:4", "e:5", "e:4", "e:4"]
        .iter()
        .map(|of| format!(r#"<li of="{of}"></li>"#))
        .collect();
    assert_eq!(
        page.html(),
        format!(r#"<main><ul of="e:0">{rows}</ul></main>"#)
    );
    Ok(())
}

/// A row that goes from one row of a repeat to another in the commit that
/// changes what is under it, or under the row it leaves or enters: each
/// page held is the page drawn afresh, which `step` checks.
#[dialog_common::test]
async fn it_moves_a_row_whose_lists_change_in_the_same_commit() -> Result<()> {
    let document = r#"
        (concept :s/title :the xyz.s/title :as text)
        (concept :s/has :the xyz.s/has :as entity)
        (concept :s/to :the xyz.s/to :as entity)
        (concept :s/block :the xyz.s/block :as entity)
        (concept :s/log :the xyz.s.log :as {text entity})
        (concept :s/view :the xyz.s/view :as {:html any})"#;
    let cases = [
        // One of a second list of the row leaves.
        (
            r#"(?p :s/title _) (?p :s/has* ?a) (?a :s/to* ?b) (?b :s/block* ?d) (?b :s/to* ?c)
                (?view = [:main [:ul ... (distinct [:li {:of ?a} [:ul ... (distinct [:li {:of ?b} [:ol ... (distinct [:b {:of ?d}])] [:ul ... (distinct [:i {:of ?c}])]])]])]])"#,
            r#"(assert (page:1 :s/title "T")) (assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:2)) (assert (e:1 :s/to* e:3)) (assert (e:3 :s/to* e:4))"#,
            r#"(retract (e:1 :s/to* e:3)) (assert (e:2 :s/to* e:3)) (retract (e:3 :s/to* e:4))"#,
        ),
        // The same, and one enters its first list.
        (
            r#"(?p :s/title _) (?p :s/has* ?a) (?a :s/to* ?b) (?b :s/block* ?d) (?b :s/to* ?c)
                (?view = [:main [:ul ... (distinct [:li {:of ?a} [:ul ... (distinct [:li {:of ?b} [:ol ... (distinct [:b {:of ?d}])] [:ul ... (distinct [:i {:of ?c}])]])]])]])"#,
            r#"(assert (page:1 :s/title "T")) (assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:2)) (assert (e:1 :s/to* e:3)) (assert (e:3 :s/to* e:4))"#,
            r#"(retract (e:1 :s/to* e:3)) (assert (e:2 :s/to* e:3)) (retract (e:3 :s/to* e:4)) (assert (e:3 :s/block* e:4))"#,
        ),
        // In a keyed list, the row's key changes too.
        (
            r#"(?p :s/title _) (?p :s/has* ?a) (?a :s/log {?k ?b})
                (?view = [:main [:ul ... (distinct [:li {:of ?a} [:ul ... (list [:i {:of ?b}] :by ?k)]])]])"#,
            r#"(assert (page:1 :s/title "T")) (assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:2)) (assert (e:1 :s/log {"c" e:4})) (assert (e:2 :s/log {"a" e:3}))"#,
            r#"(retract (e:1 :s/log {"c" e:4})) (assert (e:2 :s/log {"c" e:4})) (assert (e:2 :s/log {"b" e:4}))"#,
        ),
        // A row leaves one that moves.
        (
            r#"(?p :s/title _) (?p :s/has* ?a) (?a :s/block* ?x) (?a :s/to* ?b) (?b :s/block* ?d) (?b :s/to* ?c)
                (?view = [:main [:ul ... (distinct [:li {:of ?a} [:ol ... (distinct [:b {:of ?x}])] [:ul ... (distinct [:li {:of ?b} [:ol ... (distinct [:b {:of ?d}])] [:ul ... (distinct [:i {:of ?c}])]])]])]])"#,
            r#"(assert (page:1 :s/title "T")) (assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:2)) (assert (page:1 :s/has* e:3)) (assert (e:1 :s/to* e:4)) (assert (e:4 :s/to* e:5)) (assert (e:3 :s/to* e:6))"#,
            r#"(retract (e:1 :s/to* e:4)) (assert (e:2 :s/to* e:4)) (retract (e:4 :s/to* e:5)) (assert (e:6 :s/to* e:5))"#,
        ),
        // A row enters one that moves.
        (
            r#"(?p :s/title _) (?p :s/has* ?a) (?a :s/to* ?b) (?b :s/to* ?c)
                (?view = [:main [:ul ... (distinct [:li {:of ?a} [:ul ... (distinct [:li {:of ?b} [:ul ... (distinct [:i {:of ?c}])]])]])]])"#,
            r#"(assert (page:1 :s/title "T")) (assert (page:1 :s/has* e:1)) (assert (page:1 :s/has* e:2)) (assert (e:1 :s/to* e:4)) (assert (e:1 :s/to* e:6)) (assert (e:6 :s/to* e:5))"#,
            r#"(retract (e:1 :s/to* e:4)) (assert (e:2 :s/to* e:4)) (retract (e:6 :s/to* e:5)) (assert (e:4 :s/to* e:5))"#,
        ),
    ];
    for (body, facts, commit) in cases {
        let mut notebook = Notebook::open().await?;
        write(&mut notebook, document).await?;
        write(&mut notebook, facts).await?;
        let view = format!("(view/html (?p :s/view ?view) {body})");
        let mut page = Page::new(
            &notebook,
            &[document, &view],
            "(select (page:1 :s/view {:html ?view}))",
        )?;
        page.step(&notebook).await?;
        write(&mut notebook, commit).await?;
        page.step(&notebook)
            .await
            .map_err(|why| anyhow::anyhow!("{why}: {commit}"))?;
    }
    Ok(())
}
