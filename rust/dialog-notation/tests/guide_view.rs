//! The examples of the guide's chapter on the view (`guide/src/view.md`),
//! each written here as it is there, in the chapter's order, on the list
//! the chapter on commands leaves: what a view answers, what is refused
//! where a view is defined, the first frame of the page, and the edits each
//! change gives.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_html::wire::{WireHost, WireOp};
use dialog_html::{Binding, Datum, Fired, HtmlNode, StringHost};
use dialog_notation::Error;
use dialog_notation::view::mount::Edit;
use dialog_notation::view::shape::ShapeError;

#[path = "support/session.rs"]
mod session;
use session::{Notebook, Page};

/// The data model and the commands, and the list as the chapter before
/// leaves it.
const LIST: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/tag :the demo.grocery/tag :as text)
(concept :grocery/shop :the demo.grocery/shop :as entity)
(concept :shop/name :the demo.shop/name :as text)
(concept :grocery/item :the demo.grocery/item
  :as {:name text :shop text :done boolean})

(rule (deduce (?item :grocery/item {:name ?name :shop ?where :done ?done}))
  (?item :grocery/name ?name :grocery/shop ?shop)
  (?shop :shop/name ?where)
  (?item :grocery/done (option ?ticked))
  ({:source (option ?ticked) :fallback false} coalesce ?done))

(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
(concept :grocery/add :the demo.grocery/add :as {:name text :shop entity})
(concept :grocery/rename :the demo.grocery/rename :as {:item entity :name text})
(concept :grocery/clear :the demo.grocery/clear :as {:shop entity})

(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/item {:done ?done})
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(rule (?item :grocery/add! {:name ?name :shop ?shop})
  (assert (?item :grocery/name ?name :grocery/shop ?shop :grocery/done false)))

(rule (_ :grocery/clear! {:shop ?shop})
  (?item :grocery/shop ?shop :grocery/done true)
  (retract (?item :grocery/name _))
  (retract (?item :grocery/shop _))
  (retract (?item :grocery/tag* _))
  (retract (?item :grocery/done _)))

(assert (shop:market :shop/name "Market"))
(assert (shop:bakery :shop/name "Bakery"))
(assert (item:3 :grocery/name "Rye bread" :grocery/shop shop:bakery :grocery/done false))
(assert (item:4 :grocery/name "Flour" :grocery/shop shop:bakery))
"#;

const BUTTER: &str = "id:2m1Z397bT2Ztft1fLQMocbw6VDzCRjc3Ar7m2RFdeMdq";

const ROW: &str = r#"
; An item as a line with a checkbox.
(view/html (?item :grocery/row [:li
                                [:input {:type "checkbox" :checked ?done
                                         :onchange (:grocery/toggle! {:item ?item})}]
                                ?name])
  (?item :grocery/item {:name ?name :done ?done}))
"#;

const SHOP: &str = r#"
; A shop: the items to get there, a field to add one, and a button to clear.
(view/html (?shop :shop/list [:section
                              [:h2 ?where]
                              [:ul ... (distinct ?row)]
                              [:form {:onsubmit {:assert (:grocery/add! {:name .currentTarget.elements.name.value
                                                                         :shop ?shop})
                                                 :prevent-default true}}
                               [:input {:name "name" :placeholder "Add an item"}]]
                              [:button {:onclick (:grocery/clear! {:shop ?shop})} "Clear the basket"]])
  (?shop :shop/name ?where)
  (?item :grocery/shop ?shop)
  (?item :grocery/row {:html ?row}))
"#;

const PAGE: &str = r#"
; The whole page.
(view/html (app:grocery :grocery/page [:main [:h1 "Groceries"] ... (distinct ?list)])
  (?shop :shop/list {:html ?list}))
"#;

const ASKED: &str = "(select (app:grocery :grocery/page {:html ?page}))";

/// A shop's section of the page, as the first frame draws it.
fn section(shop: &str, rows: &[(&str, bool)]) -> String {
    let rows: String = rows
        .iter()
        .map(|(name, done)| {
            let checked = if *done { r#" checked="""# } else { "" };
            format!(r#"<li><input type="checkbox"{checked}>{name}</li>"#)
        })
        .collect();
    format!(
        "<section><h2>{shop}</h2><ul>{rows}</ul>\
         <form><input name=\"name\" placeholder=\"Add an item\"></form>\
         <button>Clear the basket</button></section>"
    )
}

fn page(sections: &[String]) -> String {
    format!("<main><h1>Groceries</h1>{}</main>", sections.concat())
}

async fn run(notebook: &mut Notebook, text: &str) -> Result<Vec<String>> {
    let (rows, said) = notebook.submit(text).await.context(text.to_string())?;
    assert!(said.is_empty(), "{text}: {said:?}");
    Ok(rows)
}

async fn list() -> Result<Notebook> {
    let mut notebook = Notebook::open().await?;
    run(&mut notebook, LIST).await?;
    run(
        &mut notebook,
        r#"(:grocery/add! {:name "Butter" :shop shop:market})"#,
    )
    .await?;
    Ok(notebook)
}

/// The refusal of `text`.
async fn refusal(notebook: &mut Notebook, text: &str) -> Result<Error> {
    let error = notebook
        .submit(text)
        .await
        .err()
        .with_context(|| format!("{text} is accepted"))?;
    error
        .downcast::<Error>()
        .map_err(|error| anyhow::anyhow!("{text}: {error:#}"))
}

/// A row is a value, and a handler is a fact: a select of the view answers
/// the markup under `:html`, the handler in it the command with the row's
/// item, never invoked.
#[dialog_common::test]
async fn it_answers_a_row_as_markup_with_its_command_in_it() -> Result<()> {
    let mut notebook = list().await?;
    run(&mut notebook, ROW).await?;
    assert_eq!(
        run(&mut notebook, "(select (item:4 :grocery/row ?row))").await?,
        [
            "(item:4 :grocery/row {:html [:li [:input {:type \"checkbox\" :checked false \
             :onchange (:grocery/toggle! {:item item:4})}] \"Flour\"]})"
        ]
    );
    assert_eq!(
        run(&mut notebook, "(select (item:4 :grocery/done ?done))").await?,
        Vec::<String>::new()
    );
    Ok(())
}

/// What `view/html` refuses where a view is defined, and that no view is
/// kept of it: an element HTML does not have, an attribute a page must not
/// be handed, a handler that is a string, one that leaves out a member of
/// its command and names another, and one that reads past what a page gives
/// of an event.
#[dialog_common::test]
async fn it_refuses_markup_and_handlers_a_page_must_not_get() -> Result<()> {
    let mut notebook = list().await?;
    type Variant = fn(&Error) -> bool;
    let cases: [(&str, &str, Variant); 5] = [
        (
            "[:blink ?name]",
            "[:blink …] is no element a view makes",
            |error| matches!(error, Error::Shape(..)),
        ),
        (r#"[:li {:hx-get "/items"} ?name]"#, "hx-get", |error| {
            matches!(error, Error::Unsafe(..))
        }),
        (
            r#"[:li {:onclick "alert(1)"} ?name]"#,
            "a handler is a send",
            |error| matches!(error, Error::Refused(..)),
        ),
        (
            "[:li {:onclick (:grocery/toggle! {:thing ?item})} ?name]",
            "it leaves out :item and gives :thing",
            |error| matches!(error, Error::Refused(..)),
        ),
        (
            "[:input {:onchange (:grocery/rename! {:item ?item :name .target.ownerDocument.cookie})}]",
            "it reads past what a page gives of an event",
            |error| matches!(error, Error::EventRead(..)),
        ),
    ];
    for (markup, said, variant) in cases {
        let text = format!(
            "(view/html (?item :grocery/bad {markup})
               (?item :grocery/item {{:name ?name}}))"
        );
        let refused = refusal(&mut notebook, &text).await?;
        assert!(variant(&refused), "{markup}: {refused:?}");
        assert!(format!("{refused}").contains(said), "{markup}: {refused:?}");
        assert!(
            notebook
                .submit("(select (item:4 :grocery/bad ?row))")
                .await
                .is_err(),
            "{markup}: a view was kept"
        );
    }
    Ok(())
}

/// The page on a host that keeps HTML text, and on one that keeps what a
/// page is sent.
struct Drawn {
    text: Page<StringHost>,
    wire: Page<WireHost>,
    events: Vec<Binding>,
}

impl Drawn {
    async fn open(notebook: &mut Notebook) -> Result<(Self, Vec<Edit>)> {
        let mut drawn = Drawn {
            text: notebook.page(ASKED, StringHost::default()).await?,
            wire: notebook.page(ASKED, WireHost::new()).await?,
            events: Vec::new(),
        };
        let edits = drawn.frame(notebook).await?;
        Ok((drawn, edits))
    }

    /// The edits since the last frame, drawn on both hosts.
    async fn frame(&mut self, notebook: &Notebook) -> Result<Vec<Edit>> {
        let edits = notebook.frame(&mut self.text).await?;
        notebook.frame(&mut self.wire).await?;
        let ops = self.wire.html.host_mut().take();
        assert!(
            !format!("{ops:?}").contains("grocery/"),
            "the page is sent nothing of a command"
        );
        for op in ops {
            if let WireOp::Create {
                node: HtmlNode::Element { events, .. },
                ..
            }
            | WireOp::Set {
                node: HtmlNode::Element { events, .. },
                ..
            } = op
            {
                for event in events {
                    if !self.events.iter().any(|held| held.binding == event.binding) {
                        self.events.push(event);
                    }
                }
            }
        }
        Ok(edits)
    }

    fn html(&mut self) -> String {
        self.text.html.host_mut().html()
    }

    /// The command the page's event of `kind` builds that is `command`,
    /// given `typed` where the handler reads the event.
    fn fire(&self, kind: &str, typed: Option<&str>, command: &str) -> Result<String> {
        for event in self.events.iter().filter(|event| event.kind == kind) {
            let data = typed
                .iter()
                .map(|text| Datum::Text((*text).to_string()))
                .collect();
            let fired = Fired {
                binding: event.binding,
                data,
            };
            if let Ok(built) = self.wire.html.fired(&fired)
                && built.text()? == command
            {
                return Ok(command.to_string());
            }
        }
        anyhow::bail!("no {kind} on the page builds {command}")
    }
}

/// Drawing it, and one tap all the way round: the first frame is the page
/// the chapter prints with seven events and no handler in it; a tick, an
/// add and a clear through the page's own events, and a rename typed, each
/// come back as the one edit the chapter's table says.
#[dialog_common::test]
async fn it_draws_the_page_and_edits_only_what_a_change_changed() -> Result<()> {
    let mut notebook = list().await?;
    for text in [ROW, SHOP, PAGE] {
        run(&mut notebook, text).await?;
    }
    let (mut drawn, _) = Drawn::open(&mut notebook).await?;
    let bakery = section("Bakery", &[("Rye bread", false), ("Flour", false)]);
    assert_eq!(
        drawn.html(),
        page(&[bakery.clone(), section("Market", &[("Butter", false)])])
    );
    let kinds = |kind: &str| drawn.events.iter().filter(|e| e.kind == kind).count();
    assert_eq!(
        (kinds("change"), kinds("submit"), kinds("click")),
        (3, 2, 2),
        "{:?}",
        drawn.events
    );

    let tick = format!("(:grocery/toggle! {{:item {BUTTER}}})");
    let command = drawn.fire("change", None, &tick)?;
    run(&mut notebook, &command).await?;
    let edits = drawn.frame(&notebook).await?;
    assert!(
        matches!(edits.as_slice(), [Edit::Set { holes, .. }] if holes.len() == 1),
        "{edits:?}"
    );
    assert_eq!(
        drawn.html(),
        page(&[bakery.clone(), section("Market", &[("Butter", true)])])
    );

    let add = r#"(:grocery/add! {:name "Jam" :shop shop:market})"#;
    let command = drawn.fire("submit", Some("Jam"), add)?;
    run(&mut notebook, &command).await?;
    let edits = drawn.frame(&notebook).await?;
    assert!(
        matches!(edits.as_slice(), [Edit::Insert { .. }]),
        "{edits:?}"
    );
    assert_eq!(
        drawn.html(),
        page(&[
            bakery.clone(),
            section("Market", &[("Butter", true), ("Jam", false)])
        ])
    );

    run(
        &mut notebook,
        r#"(assert (shop:market :shop/name "Farmers market"))"#,
    )
    .await?;
    let edits = drawn.frame(&notebook).await?;
    assert!(
        matches!(edits.as_slice(), [Edit::Set { holes, .. }] if holes.len() == 1),
        "{edits:?}"
    );

    let clear = "(:grocery/clear! {:shop shop:market})";
    let command = drawn.fire("click", None, clear)?;
    run(&mut notebook, &command).await?;
    let edits = drawn.frame(&notebook).await?;
    assert!(
        matches!(edits.as_slice(), [Edit::Remove { .. }]),
        "{edits:?}"
    );
    assert_eq!(
        drawn.html(),
        page(&[bakery, section("Farmers market", &[("Jam", false)])])
    );
    Ok(())
}

/// A list is rows, spread: a shop with no items still has its section, with
/// an empty list.
#[dialog_common::test]
async fn it_draws_a_shop_that_has_no_items() -> Result<()> {
    let mut notebook = list().await?;
    for text in [ROW, SHOP, PAGE] {
        run(&mut notebook, text).await?;
    }
    run(&mut notebook, r#"(assert (shop:deli :shop/name "Deli"))"#).await?;
    let (mut drawn, _) = Drawn::open(&mut notebook).await?;
    assert!(
        drawn.html().contains(&section("Deli", &[])),
        "{}",
        drawn.html()
    );
    Ok(())
}

/// An item with how many to get, where Bob said, as the chapter writes it.
const LINE: &str = r#"
(view/html (?item :grocery/line [:li ?name (option [:b ?n])])
  (?item :grocery/name ?name)
  (?item :grocery/quantity (option ?n)))
"#;

/// What may be missing: the select's answers and each row of the chapter's
/// table, drawn for an item with no quantity, and the one edit it takes when
/// Bob adds one.
#[dialog_common::test]
async fn it_leaves_out_what_is_marked_where_a_quantity_is_missing() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    run(
        &mut notebook,
        "(concept :grocery/name :the demo.grocery/name :as text)
         (concept :grocery/quantity :the demo.grocery/quantity :as (option natural))
         (concept :grocery/note :the demo.grocery/note
           :as {:item entity :n (option natural)})
         (assert (item:1 :grocery/name \"Oat milk\" :grocery/quantity 2))
         (assert (item:2 :grocery/name \"Eggs\"))",
    )
    .await?;
    run(&mut notebook, LINE).await?;
    assert_eq!(
        run(
            &mut notebook,
            "(select (?item :grocery/line {:html ?line}))"
        )
        .await?,
        [
            r#"(item:1 :grocery/line {:html [:li "Oat milk" [:b 2]]})"#,
            r#"(item:2 :grocery/line {:html [:li "Eggs"]})"#
        ]
    );
    let eggs = "(select (item:2 :grocery/line {:html ?line}))";
    let mut page = notebook.page(eggs, StringHost::default()).await?;
    notebook.frame(&mut page).await?;
    assert_eq!(page.html.host().html(), "<li>Eggs</li>");
    run(&mut notebook, "(assert (item:2 :grocery/quantity 12))").await?;
    let edits = notebook.frame(&mut page).await?;
    assert_eq!(edits.len(), 1, "{edits:?}");
    assert_eq!(page.html.host().html(), "<li>Eggs<b>12</b></li>");
    run(&mut notebook, "(retract (item:2 :grocery/quantity 12))").await?;

    let send = "(:grocery/note! {:item item:2})";
    for (at, (markup, drawn, sent)) in [
        ("[:li ?name [:b (option ?n)]]", "<li>Eggs<b></b></li>", None),
        ("[:li {:title (option ?n)} ?name]", "<li>Eggs</li>", None),
        (
            r#"[:li {:title (option ["Get " ?n])} ?name]"#,
            "<li>Eggs</li>",
            None,
        ),
        (
            "[:li {:onclick (:grocery/note! {:item ?item :n (option ?n)})} ?name]",
            "<li>Eggs</li>",
            Some(send),
        ),
        (
            "[:li {:onclick (option (:grocery/note! {:item ?item :n ?n}))} ?name]",
            "<li>Eggs</li>",
            None,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let view = LINE
            .replace("[:li ?name (option [:b ?n])]", markup)
            .replace(":grocery/line", &format!(":grocery/line-{at}"));
        run(&mut notebook, &view).await?;
        let eggs = eggs.replace(":grocery/line", &format!(":grocery/line-{at}"));
        let mut page = notebook.page(&eggs, StringHost::default()).await?;
        notebook.frame(&mut page).await?;
        assert_eq!(page.html.host().html(), drawn, "{markup}");
        let fired = page.html.fired(&Fired {
            binding: 0,
            data: Vec::new(),
        });
        match sent {
            Some(sent) => assert_eq!(fired?.text()?, sent, "{markup}"),
            None => assert!(fired.is_err(), "{markup}: {fired:?}"),
        }
    }
    let some = LINE
        .replace("(option [:b ?n])", "[:b (some ?n)]")
        .replace(":grocery/line", ":grocery/line-some");
    run(&mut notebook, &some).await?;
    assert_eq!(
        notebook
            .submit("(select (?item :grocery/line-some {:html ?line}))")
            .await?
            .0,
        [r#"(item:1 :grocery/line-some {:html [:li "Oat milk" [:b 2]]})"#],
        "the item with no quantity has no page"
    );
    let refused = refusal(&mut notebook, &LINE.replace("(option [:b ?n])", "?n")).await?;
    assert!(
        matches!(&refused, Error::Shape(ShapeError::Unmarked { variable, .. }) if variable == "n"),
        "{refused:?}"
    );
    Ok(())
}
