//! The HTML applier in a page's DOM: a row moved by the mount is the
//! element the page already holds, placed again, so what a person did
//! in it stays. An input moved to another list keeps the text typed
//! into it, its selection, and, where the page can move a node without
//! taking it out (`moveBefore`), its focus.
//!
//! Browser only: it needs a DOM, which a dedicated worker has not. The
//! native tests of the applier, `tests/html.rs`, run on a host that keeps
//! a tree as a page does.
#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

use dialog_corpus::Value;
use dialog_html::{BrowserHost, HtmlMount};
use dialog_notation::compiler::check;
use dialog_notation::view::mount::{
    Broadcast, Holes, LevelBatch, LevelChange, LevelRow, LevelSnapshot, Mount, RowKey,
};
use dialog_notation::view::places::{Places, Repeat};
use dialog_notation::{Analyzer, Step};
use wasm_bindgen::{JsCast as _, JsValue};
use wasm_bindgen_test::wasm_bindgen_test;
use web_sys::{Element, HtmlElement, HtmlInputElement, HtmlTextAreaElement};

wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

/// Notebooks, each a section of its cards, a card an input of its
/// title.
const NOTEBOOKS: &str = r#"
    (concept :notebook/name :the xyz.notebook/name :as text)
    (concept :card/notebook :the xyz.card/notebook :as entity)
    (concept :card/title :the xyz.card/title :as text)
    (concept :card/item :the xyz.card/item :as {:html any})
    (concept :notebook/cards :the xyz.notebook/cards :as {:html any})
    (view/html (?c :card/item ?item)
      (?c :card/title ?title)
      (?item = [:li [:input {:name ?title}]]))
    (view/html (?n :notebook/cards ?view)
      (?n :notebook/name ?name)
      (?c :card/notebook ?n)
      (?c :card/item {:html ?item})
      (?view = [:section [:h2 ?name] [:ul ... (distinct ?item)]]))"#;

/// The select of the notebooks' sections.
const SECTIONS: &str = "(select (?n :notebook/cards {:html ?view}))";

fn failed(error: impl std::fmt::Display) -> JsValue {
    JsValue::from_str(&error.to_string())
}

/// The places of [`NOTEBOOKS`] with its card drawn as `card`, which may
/// say `?title`.
fn places_with(card: &str) -> Result<Places, JsValue> {
    places_of(
        &NOTEBOOKS.replace("[:li [:input {:name ?title}]]", card),
        SECTIONS,
    )
}

/// The places of the view `select` selects, checked by `documents`.
fn places_of(documents: &str, select: &str) -> Result<Places, JsValue> {
    let mut analyzer = Analyzer::new()
        .map_err(failed)?
        .with_policies(dialog_html::policies());
    for text in [documents, select] {
        let checked = check(&analyzer, text);
        analyzer.applied(&checked);
        if let Some(refused) = checked.refusals().next() {
            return Err(failed(format!(
                "refused: {} {:?}",
                refused.message, refused.path
            )));
        }
        if let Some(subscription) = checked.steps().iter().find_map(|step| match step {
            Step::Subscribed(subscription) => Some(subscription),
            _ => None,
        }) {
            return Places::shaped(&subscription.shaped, &dialog_html::policies()).map_err(failed);
        }
    }
    Err(failed(format!("no view: {select}")))
}

fn key(name: &str) -> RowKey {
    RowKey::new([("this", Some(Value::String(name.into())))])
}

/// A row of `repeat` keyed `name`, each hole of it given `text`.
fn row(repeat: &Repeat, name: &str, text: &str, children: Vec<LevelRow>) -> LevelRow {
    let holes: Holes = repeat
        .holes
        .iter()
        .map(|hole| (hole.field.clone(), Some(Value::String(text.into()))))
        .collect();
    LevelRow {
        key: key(name),
        holes,
        children,
    }
}

/// With `moveBefore` where the page has it: the node never leaves the
/// document. Chromium 144 (CI's web job) keeps the input's value through
/// `moveBefore` but not its selection, which the host gives back; Chrome
/// 158 keeps both. Where the page has no `moveBefore` this takes the
/// fallback, and its focus is not checked: the fallback is checked in
/// full by the test below.
#[wasm_bindgen_test]
fn it_moves_an_input_keeping_what_was_typed_its_selection_and_focus() -> Result<(), JsValue> {
    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let probe: JsValue = document.create_element("div")?.into();
    let moves_in_place = js_sys::Reflect::has(&probe, &JsValue::from_str("moveBefore"))?;
    moved(true, moves_in_place)
}

/// Without `moveBefore`, as a page that has none moves: the node is
/// taken out and put back, and the host gives back its focus and its
/// selection.
#[wasm_bindgen_test]
fn it_moves_an_input_without_move_before_and_gives_back_its_focus() -> Result<(), JsValue> {
    moved(false, true)
}

/// Move a card whose input was typed into, selected and focused, with
/// `moveBefore` used or not, and check what the input kept; its focus
/// is checked where `focus` says it is kept.
fn moved(move_before: bool, focus: bool) -> Result<(), JsValue> {
    let places = places_with("[:li [:input {:name ?title}]]")?;
    let [chain] = places.chains() else {
        return Err(failed(format!("one chain: {:?}", places.chains())));
    };
    let chain = chain.id.clone();
    let section = places.get(&chain, 0).ok_or("the section")?.clone();
    let card = places.get(&chain, 1).ok_or("the card")?.clone();
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;

    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let root = document.create_element("div")?;
    document.body().ok_or("a body")?.append_child(&root)?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let host = match move_before {
        true => host,
        false => host.without_move_before(),
    };
    let mut html = HtmlMount::new(host, places).map_err(failed)?;

    let edits = mount
        .apply(vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![
                row(
                    &section,
                    "home",
                    "Home",
                    vec![row(&card, "milk", "Buy milk", vec![])],
                ),
                row(&section, "work", "Work", vec![]),
            ],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;

    let input: HtmlInputElement = root
        .query_selector("input")?
        .ok_or("the card's input")?
        .dyn_into()?;
    input.set_value("half typed");
    input.focus()?;
    input.set_selection_range(2, 6)?;

    let edits = mount
        .apply(vec![Broadcast::Batch(LevelBatch {
            chain,
            from: 0,
            to: 1,
            from_lineage: None,
            lineage: None,
            changes: vec![
                LevelChange::Retracted {
                    parents: vec![key("home")],
                    key: key("milk"),
                },
                LevelChange::Asserted {
                    parents: vec![key("work")],
                    row: row(&card, "milk", "Buy milk", vec![]),
                },
            ],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;

    let moved: HtmlInputElement = root
        .query_selector("section:nth-of-type(2) input")?
        .ok_or("the input under the second section")?
        .dyn_into()?;
    assert!(
        moved.is_same_node(Some(&input)),
        "the same input, placed again"
    );
    assert!(
        root.query_selector("section:nth-of-type(1) input")?
            .is_none()
    );
    assert_eq!(moved.value(), "half typed");
    assert_eq!(
        (moved.selection_start()?, moved.selection_end()?),
        (Some(2), Some(6))
    );
    if focus {
        let focused = document.active_element().ok_or("a focused element")?;
        assert!(focused.is_same_node(Some(&input)), "focus stays");
    }
    root.remove();
    Ok(())
}

/// The card of [`NOTEBOOKS`] as an input holding its title as its value.
const VALUED: &str = "[:li [:input {:value ?title}]]";

/// A `value` the view sets reaches what an input shows, after someone
/// typed into it, unless they are in it: then what they type stays, and
/// the attribute takes the view's value.
#[wasm_bindgen_test]
fn it_sets_an_inputs_value_unless_someone_is_typing_in_it() -> Result<(), JsValue> {
    let places = places_with(VALUED)?;
    let [chain] = places.chains() else {
        return Err(failed(format!("one chain: {:?}", places.chains())));
    };
    let chain = chain.id.clone();
    let section = places.get(&chain, 0).ok_or("the section")?.clone();
    let card = places.get(&chain, 1).ok_or("the card")?.clone();
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let root = document.create_element("div")?;
    document.body().ok_or("a body")?.append_child(&root)?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let mut html = HtmlMount::new(host, places).map_err(failed)?;
    let edits = mount
        .apply(vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![row(
                &section,
                "home",
                "Home",
                vec![row(&card, "milk", "Buy milk", vec![])],
            )],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    let input: HtmlInputElement = root
        .query_selector("input")?
        .ok_or("the card's input")?
        .dyn_into()?;
    assert_eq!(input.value(), "Buy milk");

    let mut generation = 0;
    let mut retitle = |mount: &mut Mount, html: &mut HtmlMount<_>, title: &str| {
        let holes: Holes = card
            .holes
            .iter()
            .map(|hole| (hole.field.clone(), Some(Value::String(title.into()))))
            .collect();
        let edits = mount
            .apply(vec![Broadcast::Batch(LevelBatch {
                chain: chain.clone(),
                from: generation,
                to: generation + 1,
                from_lineage: None,
                lineage: None,
                changes: vec![LevelChange::Changed {
                    parents: vec![key("home")],
                    key: key("milk"),
                    holes,
                }],
            })])
            .map_err(failed)?;
        generation += 1;
        html.apply(&edits).map_err(failed)
    };

    // Typed into and left: the view's next value is what it shows.
    input.set_value("typed");
    retitle(&mut mount, &mut html, "Buy oat milk")?;
    assert_eq!(input.value(), "Buy oat milk");

    // Typed into and still in it: what is typed stays.
    input.focus()?;
    input.set_value("mine");
    retitle(&mut mount, &mut html, "Buy bread")?;
    assert_eq!(input.value(), "mine");
    assert_eq!(input.get_attribute("value").as_deref(), Some("Buy bread"));
    root.remove();
    Ok(())
}

/// A site's page reads the view of the document the site is at, `(?s
/// :site/at ?d) (?d :doc/ui {:html ?ui})`. `?d` is determined by the site
/// (`:site/at` is one a subject), so the page's root is one row a site
/// (`design/views/differential-subscriptions.md` §3.1, "The root is one
/// per subject: its identity is the subject"), and going to another
/// document is a `set` of that row's holes, the same elements kept. What
/// a person typed into an input of the document they left, and is still
/// in, stays in the input now showing the other document: the hazard of
/// that rule, kept here as it stands (a spec question of 2026-12-13).
#[wasm_bindgen_test]
fn it_keeps_what_was_typed_for_one_document_when_the_site_goes_to_another() -> Result<(), JsValue> {
    let places = places_of(
        r#"
        (concept :site/at :the xyz.site/at :as entity)
        (concept :doc/title :the xyz.doc/title :as text)
        (concept :doc/ui :the xyz.doc/ui :as {:html any})
        (concept :site/page :the xyz.site/page :as {:html any})
        (view/html (?d :doc/ui ?v)
          (?d :doc/title ?t)
          (?v = [:article [:input {:value ?t}]]))
        (view/html (?s :site/page ?p)
          (?s :site/at ?d)
          (?d :doc/ui {:html ?ui})
          (?p = [:main ?ui]))"#,
        "(select (?s :site/page {:html ?p}))",
    )?;
    let [chain] = places.chains() else {
        return Err(failed(format!("one chain: {:?}", places.chains())));
    };
    let chain = chain.id.clone();
    let page = places.get(&chain, 0).ok_or("the page")?.clone();
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let root = document.create_element("div")?;
    document.body().ok_or("a body")?.append_child(&root)?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let mut html = HtmlMount::new(host, places).map_err(failed)?;
    let edits = mount
        .apply(vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![row(&page, "site:1", "One", vec![])],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    let input: HtmlInputElement = root
        .query_selector("input")?
        .ok_or("the document's input")?
        .dyn_into()?;
    assert_eq!(input.value(), "One");
    input.focus()?;
    input.set_value("typed for One");

    let holes: Holes = page
        .holes
        .iter()
        .map(|hole| (hole.field.clone(), Some(Value::String("Two".into()))))
        .collect();
    let edits = mount
        .apply(vec![Broadcast::Batch(LevelBatch {
            chain: chain.clone(),
            from: 0,
            to: 1,
            from_lineage: None,
            lineage: None,
            changes: vec![LevelChange::Changed {
                parents: vec![],
                key: key("site:1"),
                holes,
            }],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    let now: HtmlInputElement = root
        .query_selector("input")?
        .ok_or("the document's input")?
        .dyn_into()?;
    assert!(now.is_same_node(Some(&input)), "the same input, set");
    assert_eq!(input.get_attribute("value").as_deref(), Some("Two"));
    assert_eq!(input.value(), "typed for One", "what was typed stays");
    root.remove();
    Ok(())
}

/// An attribute the element or the page set on itself is its own: a Set
/// of the view's attributes leaves it, as a custom element that marks
/// itself keeps its mark when the view's title changes.
#[wasm_bindgen_test]
fn it_leaves_an_attribute_the_view_did_not_write() -> Result<(), JsValue> {
    let places = places_with(VALUED)?;
    let [chain] = places.chains() else {
        return Err(failed(format!("one chain: {:?}", places.chains())));
    };
    let chain = chain.id.clone();
    let section = places.get(&chain, 0).ok_or("the section")?.clone();
    let card = places.get(&chain, 1).ok_or("the card")?.clone();
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let root = document.create_element("div")?;
    document.body().ok_or("a body")?.append_child(&root)?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let mut html = HtmlMount::new(host, places).map_err(failed)?;
    let edits = mount
        .apply(vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![row(
                &section,
                "home",
                "Home",
                vec![row(&card, "milk", "Buy milk", vec![])],
            )],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    let input = root.query_selector("input")?.ok_or("the card's input")?;
    input.set_attribute("class", "marked-by-itself")?;
    let holes: Holes = card
        .holes
        .iter()
        .map(|hole| {
            (
                hole.field.clone(),
                Some(Value::String("Buy oat milk".into())),
            )
        })
        .collect();
    let edits = mount
        .apply(vec![Broadcast::Batch(LevelBatch {
            chain,
            from: 0,
            to: 1,
            from_lineage: None,
            lineage: None,
            changes: vec![LevelChange::Changed {
                parents: vec![key("home")],
                key: key("milk"),
                holes,
            }],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    assert_eq!(
        input.get_attribute("value").as_deref(),
        Some("Buy oat milk")
    );
    assert_eq!(
        input.get_attribute("class").as_deref(),
        Some("marked-by-itself"),
        "its own attribute stays"
    );
    root.remove();
    Ok(())
}

/// An element that replaces what it holds takes the mount's nodes out
/// of the page: the next edit of one is refused as detached, not applied
/// to a node no one sees.
#[wasm_bindgen_test]
fn it_refuses_to_edit_a_node_the_page_took_out() -> Result<(), JsValue> {
    let places = places_with(VALUED)?;
    let [chain] = places.chains() else {
        return Err(failed(format!("one chain: {:?}", places.chains())));
    };
    let chain = chain.id.clone();
    let section = places.get(&chain, 0).ok_or("the section")?.clone();
    let card = places.get(&chain, 1).ok_or("the card")?.clone();
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let root = document.create_element("div")?;
    document.body().ok_or("a body")?.append_child(&root)?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let mut html = HtmlMount::new(host, places).map_err(failed)?;
    let edits = mount
        .apply(vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![row(
                &section,
                "home",
                "Home",
                vec![row(&card, "milk", "Buy milk", vec![])],
            )],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    root.query_selector("section")?
        .ok_or("the section")?
        .set_inner_html("<p>the element's own</p>");
    let holes: Holes = card
        .holes
        .iter()
        .map(|hole| {
            (
                hole.field.clone(),
                Some(Value::String("Buy oat milk".into())),
            )
        })
        .collect();
    let edits = mount
        .apply(vec![Broadcast::Batch(LevelBatch {
            chain,
            from: 0,
            to: 1,
            from_lineage: None,
            lineage: None,
            changes: vec![LevelChange::Changed {
                parents: vec![key("home")],
                key: key("milk"),
                holes,
            }],
        })])
        .map_err(failed)?;
    let refused = html.apply(&edits);
    assert!(
        matches!(refused, Err(dialog_html::HtmlError::Detached)),
        "{refused:?}"
    );
    root.remove();
    Ok(())
}

/// An empty element under the page's body, to mount on.
fn mount_root() -> Result<(web_sys::Document, Element), JsValue> {
    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let root = document.create_element("div")?;
    document.body().ok_or("a body")?.append_child(&root)?;
    Ok((document, root))
}

/// A view drawn once as text, parsed by the page, is the tree a page
/// draws of it: a void element, `br`, `img`, `input`, is written with no
/// end tag, so the parse holds no second `br` and nothing out of place.
#[wasm_bindgen_test]
fn it_draws_once_as_text_the_tree_the_page_draws() -> Result<(), JsValue> {
    const VOID: &str = r#"
        (concept :note/text :the xyz.note/text :as text)
        (concept :note/item :the xyz.note/item :as {:html any})
        (view/html (?n :note/item ?item)
          (?n :note/text ?text)
          (?item = [:p ?text [:br] [:img {:src "/a.png" :alt ?text}] [:input {:value ?text}] "end"]))"#;
    let places = places_of(VOID, "(select (?n :note/item {:html ?item}))")?;
    let [chain] = places.chains() else {
        return Err(failed(format!("one chain: {:?}", places.chains())));
    };
    let chain = chain.id.clone();
    let note = places.get(&chain, 0).ok_or("the note")?.clone();
    let frame = || {
        vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![row(&note, "n1", "hi", vec![])],
        })]
    };
    let text = dialog_html::render(places.clone(), frame()).map_err(failed)?;
    let (document, root) = mount_root()?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let mut html = HtmlMount::new(host, places.clone()).map_err(failed)?;
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    html.apply(&mount.apply(frame()).map_err(failed)?)
        .map_err(failed)?;
    let parsed = document.create_element("div")?;
    parsed.set_inner_html(&text);
    let p = parsed.query_selector("p")?.ok_or("the parsed p")?;
    // Text, `br`, `img`, `input`, text: no `br` the end tag made.
    let children = js_sys::Reflect::get(&p, &JsValue::from_str("childNodes"))?;
    let count = js_sys::Reflect::get(&children, &JsValue::from_str("length"))?;
    assert_eq!(count.as_f64(), Some(5.0), "{text}");
    assert_eq!(parsed.child_element_count(), 1, "{text}");
    assert_eq!(parsed.inner_html(), root.inner_html());
    root.remove();
    Ok(())
}

/// A keyword the template writes is the text the same keyword of a row
/// is in the page, without its colon, in an attribute and as text: first
/// drawn, and after the row's keyword changed.
#[wasm_bindgen_test]
fn it_draws_a_constant_as_the_same_value_of_a_row() -> Result<(), JsValue> {
    const KINDS: &str = r#"
        (concept :thing/kind :the xyz.thing/kind :as keyword)
        (concept :thing/item :the xyz.thing/item :as {:html any})
        (view/html (?t :thing/item ?item)
          (?t :thing/kind ?kind)
          (?item = [:p {:data-a :xyz.tonk/x :data-b ?kind :aria-busy true} [:u :xyz.tonk/x] [:i ?kind]]))"#;
    let places = places_of(KINDS, "(select (?t :thing/item {:html ?item}))")?;
    let [chain] = places.chains() else {
        return Err(failed(format!("one chain: {:?}", places.chains())));
    };
    let chain = chain.id.clone();
    let thing = places.get(&chain, 0).ok_or("the thing")?.clone();
    let kind = |name: &str| -> Result<Holes, JsValue> {
        let held = Value::Entity(format!("{name}:").parse().map_err(failed)?);
        Ok(thing
            .holes
            .iter()
            .map(|hole| (hole.field.clone(), Some(held.clone())))
            .collect())
    };
    let (_, root) = mount_root()?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let mut html = HtmlMount::new(host, places.clone()).map_err(failed)?;
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    let edits = mount
        .apply(vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![LevelRow {
                key: key("one"),
                holes: kind("xyz.tonk/x")?,
                children: vec![],
            }],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    assert_eq!(
        root.inner_html(),
        r#"<p data-a="xyz.tonk/x" data-b="xyz.tonk/x" aria-busy="true"><u>xyz.tonk/x</u><i>xyz.tonk/x</i></p>"#
    );
    let edits = mount
        .apply(vec![Broadcast::Batch(LevelBatch {
            chain,
            from: 0,
            to: 1,
            from_lineage: None,
            lineage: None,
            changes: vec![LevelChange::Changed {
                parents: vec![],
                key: key("one"),
                holes: kind("open")?,
            }],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    assert_eq!(
        root.inner_html(),
        r#"<p data-a="xyz.tonk/x" data-b="open" aria-busy="true"><u>xyz.tonk/x</u><i>open</i></p>"#
    );
    root.remove();
    Ok(())
}

/// A box the view ticks, unticks and ticks again follows it, its
/// `checked` attribute there or not and what the page shows with it:
/// on a box no one touched, whose attribute drives it, and on one someone
/// ticked, whose attribute no longer does.
#[wasm_bindgen_test]
fn it_ticks_and_unticks_a_box_as_the_view_says() -> Result<(), JsValue> {
    for touched in [false, true] {
        ticked(touched)?;
    }
    Ok(())
}

fn ticked(touched: bool) -> Result<(), JsValue> {
    const DONE: &str = r#"
        (concept :todo/done :the xyz.todo/done :as boolean)
        (concept :todo/item :the xyz.todo/item :as {:html any})
        (view/html (?t :todo/item ?item)
          (?t :todo/done ?done)
          (?item = [:input {:type "checkbox" :checked ?done}]))"#;
    let places = places_of(DONE, "(select (?t :todo/item {:html ?item}))")?;
    let [chain] = places.chains() else {
        return Err(failed(format!("one chain: {:?}", places.chains())));
    };
    let chain = chain.id.clone();
    let item = places.get(&chain, 0).ok_or("the item")?.clone();
    let done = |value: bool| -> Holes {
        item.holes
            .iter()
            .map(|hole| (hole.field.clone(), Some(Value::Boolean(value))))
            .collect()
    };
    let (_, root) = mount_root()?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let mut html = HtmlMount::new(host, places.clone()).map_err(failed)?;
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    let edits = mount
        .apply(vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![LevelRow {
                key: key("milk"),
                holes: done(true),
                children: vec![],
            }],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    let input: HtmlInputElement = root.query_selector("input")?.ok_or("the box")?.dyn_into()?;
    assert!(input.checked(), "ticked (touched: {touched})");
    if touched {
        // Unticked and ticked again by hand: its attribute no longer
        // drives it.
        input.click();
        input.click();
        assert!(input.checked());
    }
    for (generation, value) in [(0, false), (1, true)] {
        let edits = mount
            .apply(vec![Broadcast::Batch(LevelBatch {
                chain: chain.clone(),
                from: generation,
                to: generation + 1,
                from_lineage: None,
                lineage: None,
                changes: vec![LevelChange::Changed {
                    parents: vec![],
                    key: key("milk"),
                    holes: done(value),
                }],
            })])
            .map_err(failed)?;
        html.apply(&edits).map_err(failed)?;
        assert_eq!(
            input.checked(),
            value,
            "shown as the view says (touched: {touched})"
        );
        assert_eq!(
            input.has_attribute("checked"),
            value,
            "its attribute there or not (touched: {touched})"
        );
    }
    root.remove();
    Ok(())
}

/// Draw a card, `card` its markup, under the first of two sections; let
/// `touch` act in it as a person would; then move the card under the
/// second section, by `moveBefore` where `move_before` says and the page
/// has it, and by taking it out and putting it back where not. The mount
/// root is given back, to be looked at and then removed.
fn move_card(
    card: &str,
    move_before: bool,
    touch: impl FnOnce(&Element) -> Result<(), JsValue>,
) -> Result<Element, JsValue> {
    let places = places_with(card)?;
    let [chain] = places.chains() else {
        return Err(failed(format!("one chain: {:?}", places.chains())));
    };
    let chain = chain.id.clone();
    let section = places.get(&chain, 0).ok_or("the section")?.clone();
    let item = places.get(&chain, 1).ok_or("the card")?.clone();
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let root = document.create_element("div")?;
    document.body().ok_or("a body")?.append_child(&root)?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let host = match move_before {
        true => host,
        false => host.without_move_before(),
    };
    let mut html = HtmlMount::new(host, places).map_err(failed)?;
    let edits = mount
        .apply(vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.clone(),
            generation: 0,
            lineage: None,
            rows: vec![
                row(
                    &section,
                    "home",
                    "Home",
                    vec![row(&item, "milk", "Buy milk", vec![])],
                ),
                row(&section, "work", "Work", vec![]),
            ],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    let drawn = root.query_selector("li")?.ok_or("the card")?;
    touch(&drawn)?;
    let edits = mount
        .apply(vec![Broadcast::Batch(LevelBatch {
            chain,
            from: 0,
            to: 1,
            from_lineage: None,
            lineage: None,
            changes: vec![
                LevelChange::Retracted {
                    parents: vec![key("home")],
                    key: key("milk"),
                },
                LevelChange::Asserted {
                    parents: vec![key("work")],
                    row: row(&item, "milk", "Buy milk", vec![]),
                },
            ],
        })])
        .map_err(failed)?;
    html.apply(&edits).map_err(failed)?;
    let moved = root
        .query_selector("section:nth-of-type(2) li")?
        .ok_or("the card under the second section")?;
    assert!(
        moved.is_same_node(Some(&drawn)),
        "the same card, placed again"
    );
    Ok(root)
}

/// The element the page has focused, where it is `element`.
fn focused_on(element: &Element) -> Result<bool, JsValue> {
    let document = element.owner_document().ok_or("a document")?;
    Ok(document
        .active_element()
        .is_some_and(|active| active.is_same_node(Some(element))))
}

/// A focused text area moved keeps its selection, a backward one, and
/// how far it is scrolled, which taking it out resets. On both paths:
/// Chromium 144 (CI's web job) loses the selection through `moveBefore`,
/// so that path is checked there, not where the page keeps it.
#[wasm_bindgen_test]
fn it_moves_a_textarea_keeping_a_backward_selection_and_its_scroll() -> Result<(), JsValue> {
    for move_before in [true, false] {
        let mut scrolled = 0.0;
        let root = move_card("[:li {:title ?title} [:textarea]]", move_before, |card| {
            let area: HtmlTextAreaElement = card
                .query_selector("textarea")?
                .ok_or("the text area")?
                .dyn_into()?;
            area.set_attribute("style", "height: 3em")?;
            area.set_value(
                &(0..60)
                    .map(|line| format!("line {line}\n"))
                    .collect::<String>(),
            );
            area.focus()?;
            area.set_selection_range_with_direction(20, 40, "backward")?;
            area.set_scroll_top(120.0);
            scrolled = area.scroll_top();
            Ok(())
        })?;
        let area: HtmlTextAreaElement = root
            .query_selector("textarea")?
            .ok_or("the text area")?
            .dyn_into()?;
        assert!(scrolled > 0.0, "the text area scrolls ({move_before})");
        assert_eq!(
            (
                area.selection_start()?,
                area.selection_end()?,
                area.selection_direction()?
            ),
            (Some(20), Some(40), Some("backward".to_string())),
            "its selection ({move_before})"
        );
        assert_eq!(area.scroll_top(), scrolled, "its scroll ({move_before})");
        assert!(focused_on(&area)?, "its focus ({move_before})");
        root.remove();
    }
    Ok(())
}

/// A selection in a `contenteditable`, from one text node into another
/// and backward, is the page's, not a field's: it is given back by its
/// nodes and offsets, which keeps its direction. On both paths.
#[wasm_bindgen_test]
fn it_moves_a_contenteditable_keeping_a_selection_across_two_text_nodes() -> Result<(), JsValue> {
    for move_before in [true, false] {
        let mut ends = None;
        let root = move_card(
            "[:li {:title ?title} [:div {:contenteditable \"true\"} \"alpha \" [:b \"beta\"]]]",
            move_before,
            |card| {
                let editable: HtmlElement = card
                    .query_selector("div")?
                    .ok_or("the editable")?
                    .dyn_into()?;
                let alpha = editable.first_child().ok_or("the first text")?;
                let beta = card
                    .query_selector("b")?
                    .and_then(|bold| bold.first_child())
                    .ok_or("the second text")?;
                editable.focus()?;
                let selection = web_sys::window()
                    .and_then(|window| window.get_selection().ok().flatten())
                    .ok_or("a selection")?;
                selection.set_base_and_extent(&beta, 3, &alpha, 2)?;
                ends = Some((beta, alpha));
                Ok(())
            },
        )?;
        let (beta, alpha) = ends.ok_or("the text nodes")?;
        let selection = web_sys::window()
            .and_then(|window| window.get_selection().ok().flatten())
            .ok_or("a selection")?;
        assert!(
            selection
                .anchor_node()
                .is_some_and(|node| node.is_same_node(Some(&beta)))
                && selection.anchor_offset() == 3,
            "its anchor, in the second text ({move_before})"
        );
        assert!(
            selection
                .focus_node()
                .is_some_and(|node| node.is_same_node(Some(&alpha)))
                && selection.focus_offset() == 2,
            "its focus end, in the first text ({move_before})"
        );
        let editable = root.query_selector("div")?.ok_or("the editable")?;
        assert!(focused_on(&editable)?, "its focus ({move_before})");
        root.remove();
    }
    Ok(())
}

/// A focused button moved keeps the focus. On both paths.
#[wasm_bindgen_test]
fn it_moves_a_focused_button_keeping_its_focus() -> Result<(), JsValue> {
    for move_before in [true, false] {
        let root = move_card(
            "[:li {:title ?title} [:button \"Go\"]]",
            move_before,
            |card| {
                let button: HtmlElement = card
                    .query_selector("button")?
                    .ok_or("the button")?
                    .dyn_into()?;
                button.focus()
            },
        )?;
        let button = root.query_selector("button")?.ok_or("the button")?;
        assert!(focused_on(&button)?, "its focus ({move_before})");
        root.remove();
    }
    Ok(())
}

/// A card whose button rates it, as `tests/events.rs` draws it.
#[cfg(feature = "wire")]
const RATED: &str = r#"
    (concept :card/title :the xyz.card/title :as text)
    (concept :card/item :the xyz.card/item :as {:html any})
    (concept :card/rate :the xyz.card/rate :as {:card entity :title text :stars natural :said text})
    (view/html (?c :card/item ?item)
      (?c :card/title ?title)
      (?item = [:button {:title ?title
                         :onclick (:card/rate! {:card ?c :title ?title :stars 3
                                               :said .target.value})}
                 ?title]))"#;

/// One click on a page builds the command a page across a wire builds
/// from the same read: the in-page host and the wire host share the
/// binding table and the build step, so the embedder has one path.
#[cfg(feature = "wire")]
#[wasm_bindgen_test]
fn it_builds_the_same_command_from_a_click_in_the_page_and_across_a_wire() -> Result<(), JsValue> {
    use dialog_html::wire::{WireHost, WireOp};
    use dialog_html::{Fired, HtmlNode};

    let snapshot = |places: &Places| -> Result<Vec<Broadcast>, JsValue> {
        let [chain] = places.chains() else {
            return Err(failed("one chain"));
        };
        let card = Value::Entity("card:1".parse().map_err(failed)?);
        Ok(vec![Broadcast::Snapshot(LevelSnapshot {
            chain: chain.id.clone(),
            generation: 0,
            lineage: None,
            rows: vec![LevelRow {
                key: RowKey::new([("c", Some(card.clone()))]),
                holes: [
                    ("c".to_string(), Some(card)),
                    ("title".to_string(), Some(Value::String("Milk".into()))),
                ]
                .into_iter()
                .collect(),
                children: Vec::new(),
            }],
        })])
    };
    let places = places_of(RATED, "(select (?c :card/item {:html ?item}))")?;

    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let root = document.create_element("div")?;
    document.body().ok_or("a body")?.append_child(&root)?;
    let woken = std::rc::Rc::new(std::cell::Cell::new(0));
    let wake = woken.clone();
    let host = BrowserHost::new(root.clone(), move || wake.set(wake.get() + 1)).map_err(failed)?;
    let mut page = HtmlMount::new(host, places.clone()).map_err(failed)?;
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    page.apply(&mount.apply(snapshot(&places)?).map_err(failed)?)
        .map_err(failed)?;
    let button: HtmlElement = root
        .query_selector("button")?
        .ok_or("the button")?
        .dyn_into()?;
    button.set_attribute("value", "five")?;
    button.click();
    assert_eq!(woken.get(), 1, "the embedder is woken once");
    let [fired] = page
        .host_mut()
        .take_fired()
        .try_into()
        .map_err(|all: Vec<Fired>| failed(format!("one fired: {all:?}")))?;
    let in_page = page.fired(&fired).map_err(failed)?;
    // A `Set` gives the button its binding again: its old listener is
    // taken off, so a click after it fires once, under the same id.
    let [chain] = places.chains() else {
        return Err(failed("one chain"));
    };
    page.apply(
        &mount
            .apply(vec![Broadcast::Batch(LevelBatch {
                chain: chain.id.clone(),
                from: 0,
                to: 1,
                from_lineage: None,
                lineage: None,
                changes: vec![LevelChange::Changed {
                    parents: Vec::new(),
                    key: RowKey::new([(
                        "c",
                        Some(Value::Entity("card:1".parse().map_err(failed)?)),
                    )]),
                    holes: [("title".to_string(), Some(Value::String("Oat milk".into())))]
                        .into_iter()
                        .collect(),
                }],
            })])
            .map_err(failed)?,
    )
    .map_err(failed)?;
    assert_eq!(button.get_attribute("title").as_deref(), Some("Oat milk"));
    button.click();
    let again = page.host_mut().take_fired();
    assert_eq!(again.len(), 1, "one listener after the set: {again:?}");
    assert_eq!(again[0].binding, fired.binding);

    let mut wired = HtmlMount::new(WireHost::new(), places.clone()).map_err(failed)?;
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    wired
        .apply(&mount.apply(snapshot(&places)?).map_err(failed)?)
        .map_err(failed)?;
    let binding = wired
        .host_mut()
        .take()
        .into_iter()
        .find_map(|op| match op {
            WireOp::Create {
                node: HtmlNode::Element { tag, events, .. },
                ..
            } if tag == "button" => events.first().map(|event| event.binding),
            _ => None,
        })
        .ok_or("the button's binding")?;
    let across = wired
        .fired(&Fired {
            binding,
            data: fired.data.clone(),
            command: None,
        })
        .map_err(failed)?;

    assert_eq!(in_page, across);
    assert!(
        in_page.fields.contains(&(
            "said".into(),
            dialog_html::Field::Read(dialog_html::Datum::Text("five".into()))
        )),
        "{in_page:?}"
    );
    root.remove();
    Ok(())
}

/// The page's applier of the wire contract (`wire.rs`, "The contract a
/// page's applier keeps"), as an embedder serves it.
#[wasm_bindgen::prelude::wasm_bindgen(module = "/src/applier.js")]
extern "C" {
    /// An applier of a stream of ops.
    type Applier;

    /// `mount(root, fire)`: an applier of ops to `root`.
    #[wasm_bindgen(js_name = mount)]
    fn mount_applier(root: &Element, fire: &js_sys::Function) -> Applier;

    /// `apply(ops)`, throwing on a stream it refuses.
    #[wasm_bindgen(method, catch)]
    fn apply(this: &Applier, ops: &JsValue) -> Result<(), JsValue>;

    /// A page kept from a host's stream.
    type Connected;

    /// `connect(root, transport, said)`.
    #[wasm_bindgen(js_name = connect)]
    fn connect_page(
        root: &Element,
        transport: &js_sys::Function,
        said: &js_sys::Function,
    ) -> Connected;

    /// Ask for the ops after where the page stands.
    #[wasm_bindgen(method)]
    fn poll(this: &Connected) -> js_sys::Promise;

    /// Settles once every request made so far is answered.
    #[wasm_bindgen(method)]
    fn settled(this: &Connected) -> js_sys::Promise;
}

#[wasm_bindgen::prelude::wasm_bindgen(inline_js = "
export function plain(kind) { return new Event(kind, { cancelable: true, bubbles: true }); }
export function custom(kind, detail) { return new CustomEvent(kind, { detail, cancelable: true }); }
export function pause(wait) { return new Promise((done) => setTimeout(done, wait)); }
export function stand_in(root) {
  return {
    tagName: root.tagName,
    ownerDocument: root.ownerDocument,
    get childNodes() { return root.childNodes; },
    replaceChildren: () => root.replaceChildren(),
    insertBefore: (node, next) => root.insertBefore(node, next),
  };
}
export function watched(node) {
  const observer = new MutationObserver(() => {});
  observer.observe(node, { childList: true });
  return observer;
}
export function scripted(replies) {
  const posted = [];
  let next = 0;
  return {
    transport: (path, body) => {
      posted.push([path, JSON.parse(JSON.stringify(body))]);
      const reply = replies[next++];
      return new Promise((resolve, reject) => setTimeout(() => (
        reply.fails ? reject(new Error(reply.fails)) : resolve(reply)
      ), reply.wait || 0));
    },
    posted: () => JSON.stringify(posted),
  };
}
")]
extern "C" {
    /// An event of `kind`, cancelable, that bubbles.
    fn plain(kind: &str) -> web_sys::Event;
    /// A custom event of `kind` whose `detail` is `detail`.
    fn custom(kind: &str, detail: &JsValue) -> web_sys::Event;

    /// What stands for `root` where a page puts something between, as tonk's
    /// does to give elements what they need as they are made.
    fn stand_in(root: &Element) -> JsValue;

    /// What sees each child that `node` is given or loses.
    type Watched;
    fn watched(node: &Element) -> Watched;
    #[wasm_bindgen(method, js_name = takeRecords)]
    fn take_records(this: &Watched) -> js_sys::Array;

    /// Settles after `wait` milliseconds.
    fn pause(wait: u32) -> js_sys::Promise;

    /// A host that answers each request with the next of `replies`, a turn
    /// or its `wait` later, or lets it fail where it says `fails`, and
    /// records what was asked.
    type Scripted;
    fn scripted(replies: &JsValue) -> Scripted;
    #[wasm_bindgen(method, getter)]
    fn transport(this: &Scripted) -> js_sys::Function;
    /// Each request asked, `[path, body]`, as JSON.
    #[wasm_bindgen(method)]
    fn posted(this: &Scripted) -> String;
}

/// A text input and a checkbox, each bound to its `change`: the first
/// five ops of a stream.
fn bound(tag: &str, attributes: serde_json::Value, binding: u32, read: &str) -> serde_json::Value {
    serde_json::json!({ "Element": {
        "tag": tag,
        "attributes": attributes,
        "events": [{
            "kind": "change",
            "binding": binding,
            "reads": [{ "Target": read }],
            "posts": true,
            "command": "a command",
            "prevent_default": false,
            "stop_propagation": false
        }]
    } })
}

/// [`bound`]'s text input, of `value`.
fn title_of(value: &str) -> serde_json::Value {
    bound("input", serde_json::json!([["value", value]]), 1, "Value")
}

fn two_controls() -> serde_json::Value {
    serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": title_of("") } },
        { "Create": { "id": 1, "node": bound("input", serde_json::json!([["type", "checkbox"]]), 2, "Checked") } },
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": null, "before": null } },
    ])
}

/// Two events fired in one turn, a title changed and a box ticked, are
/// sent one after the other: the second once the first's answer was
/// applied, from where that answer left the page. A host never sees the
/// second from where the page stood before the first, so it never refuses
/// it as behind, and the page is never drawn again from a `Begin`: the
/// elements stay the ones the page holds.
#[wasm_bindgen_test]
async fn it_sends_two_events_of_one_turn_one_after_the_other() -> Result<(), JsValue> {
    let (_, root) = mount_root()?;
    let replies = serde_json::json!([
        { "status": 200, "json": { "nonce": "7", "from": 0, "ops": two_controls() } },
        { "status": 200, "json": { "nonce": "7", "from": 5, "ops": [
            { "Set": { "id": 0, "node": element("input", serde_json::json!([["value", "typed"]])) } }
        ] } },
        { "status": 200, "json": { "nonce": "7", "from": 6, "ops": [
            { "Set": { "id": 1, "node": element("input", serde_json::json!([["type", "checkbox"], ["checked", ""]])) } }
        ] } },
    ]);
    let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
    let said = Posted::default();
    let heard = said.clone();
    let say = wasm_bindgen::closure::Closure::<dyn FnMut(JsValue)>::new(move |text: JsValue| {
        if let Some(text) = text.as_string().filter(|text| !text.is_empty()) {
            heard.borrow_mut().push(serde_json::Value::String(text));
        }
    });
    let page = connect_page(&root, &host.transport(), say.as_ref().unchecked_ref());
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    let title: HtmlInputElement = root
        .query_selector("input:not([type])")?
        .ok_or("the title")?
        .dyn_into()?;
    let checkbox: HtmlInputElement = root
        .query_selector("input[type=checkbox]")?
        .ok_or("the box")?
        .dyn_into()?;
    title.set_value("typed");
    title.dispatch_event(&plain("change"))?;
    checkbox.set_checked(true);
    checkbox.dispatch_event(&plain("change"))?;
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    let posted: serde_json::Value = serde_json::from_str(&host.posted()).map_err(failed)?;
    let posted = posted.as_array().ok_or("posted")?;
    assert_eq!(posted.len(), 3, "a poll and two events: {posted:?}");
    assert_eq!(posted[1][0], "/fired");
    assert_eq!(
        posted[1][1]["after"], 5,
        "the first from where the poll left it"
    );
    assert_eq!(posted[1][1]["fired"]["binding"], 1);
    assert_eq!(posted[2][0], "/fired");
    assert_eq!(
        posted[2][1]["after"], 6,
        "the second from where the first's answer left it"
    );
    assert_eq!(posted[2][1]["fired"]["binding"], 2);
    assert!(
        said.borrow().is_empty(),
        "nothing refused: {:?}",
        said.borrow()
    );
    assert!(
        title.is_connected() && checkbox.is_connected(),
        "the same elements: nothing drawn again"
    );
    assert_eq!(title.value(), "typed");
    assert!(checkbox.checked());
    root.remove();
    Ok(())
}

/// Cards, each an input that renames it: a card with no title is drawn as
/// any other one is.
#[cfg(feature = "wire")]
const RENAMED: &str = r#"
    (concept :card/title :the xyz.card/title :as text)
    (concept :card/item :the xyz.card/item :as {:html any})
    (concept :card/rename :the xyz.card/rename :as {:card entity :title text})
    (view/html (?c :card/item ?item)
      (?c :card/title ?title)
      (?item = [:input {:value ?title
                        :onchange (:card/rename! {:card ?c :title .target.value})}]))"#;

/// A host's stream of [`RENAMED`], as a worker keeps it, and the commands
/// it invoked.
#[cfg(feature = "wire")]
struct Cards {
    nonce: u64,
    html: HtmlMount<dialog_html::wire::WireHost>,
    ops: serde_json::Value,
    invoked: Vec<String>,
    refused: usize,
    /// Whether it knows an event of another stream by what it posts.
    knows: bool,
}

#[cfg(feature = "wire")]
impl Cards {
    /// The stream `nonce`, which draws `cards`, none with a title.
    fn drawn(nonce: u64, cards: &[&str]) -> Result<Self, JsValue> {
        let untitled: Vec<_> = cards.iter().map(|card| (*card, "")).collect();
        Self::titled(nonce, &untitled)
    }

    /// The stream `nonce`, which draws `cards`, each with its title.
    fn titled(nonce: u64, cards: &[(&str, &str)]) -> Result<Self, JsValue> {
        Self::viewed(nonce, RENAMED, "team:1", cards)
    }

    /// The stream `nonce`, which draws `cards` by the view of `source`, each
    /// with its title and all of `team`.
    fn viewed(
        nonce: u64,
        source: &str,
        team: &str,
        cards: &[(&str, &str)],
    ) -> Result<Self, JsValue> {
        let places = places_of(source, "(select (?c :card/item {:html ?item}))")?;
        let team = Value::Entity(team.parse().map_err(failed)?);
        let [chain] = places.chains() else {
            return Err(failed("one chain"));
        };
        let mut rows = Vec::new();
        for (card, title) in cards {
            let card = Value::Entity(card.parse().map_err(failed)?);
            let title = Value::String((*title).into());
            rows.push(LevelRow {
                key: RowKey::new([("c", Some(card.clone()))]),
                holes: [("c", card), ("title", title), ("team", team.clone())]
                    .into_iter()
                    .map(|(name, value)| (name.to_string(), Some(value)))
                    .collect(),
                children: Vec::new(),
            });
        }
        let snapshot = Broadcast::Snapshot(LevelSnapshot {
            chain: chain.id.clone(),
            generation: 0,
            lineage: None,
            rows,
        });
        let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
        let host = dialog_html::wire::WireHost::new();
        let mut html = HtmlMount::new(host, places).map_err(failed)?;
        html.apply(&mount.apply(vec![snapshot]).map_err(failed)?)
            .map_err(failed)?;
        let ops = serde_json::to_value(html.host_mut().take()).map_err(failed)?;
        Ok(Cards {
            nonce,
            html,
            ops,
            invoked: Vec::new(),
            refused: 0,
            knows: false,
        })
    }

    /// The whole stream.
    fn since(&self) -> serde_json::Value {
        serde_json::json!({ "nonce": self.nonce.to_string(), "from": 0, "ops": self.ops })
    }

    /// What `body`, an event, is answered: one of another stream is
    /// refused, as `Host::handler` refuses it in the layered todo.
    fn fired(&mut self, body: &serde_json::Value) -> Result<serde_json::Value, JsValue> {
        let mut fired: dialog_html::Fired =
            serde_json::from_value(body["fired"].clone()).map_err(failed)?;
        let known = self.html.posting(&fired).filter(|_| self.knows);
        if body["nonce"] == self.nonce.to_string() {
            // By its number.
        } else if let Some(binding) = known {
            fired.binding = binding;
        } else {
            self.refused += 1;
            return Ok(serde_json::json!({ "status": 409, "json": {
                "refused": "the page is of another stream", "since": self.since()
            } }));
        }
        let command = self.html.fired(&fired).map_err(failed)?;
        let command = command.send().map_err(failed)?;
        self.invoked.push(command.to_string());
        Ok(serde_json::json!({ "status": 204, "json": null }))
    }
}

/// An event that waits while the stream starts over is refused as one of
/// the stream it was fired under. Its binding's number is another card's by
/// then: sent as one of the new stream, it renames that card (#2529). Nor is
/// anything sent by an element the page took off when the stream started over.
#[cfg(feature = "wire")]
#[wasm_bindgen_test]
async fn it_never_sends_a_waiting_event_as_one_of_the_next_stream() -> Result<(), JsValue> {
    let (_, root) = mount_root()?;
    let cards = Cards::drawn(7, &["card:1", "card:2"])?;
    let cards = std::rc::Rc::new(std::cell::RefCell::new(cards));
    let host = cards.clone();
    let answer = move |path: String, body: JsValue| -> Result<JsValue, JsValue> {
        let body = String::from(js_sys::JSON::stringify(&body)?);
        let body = serde_json::from_str(&body).map_err(failed)?;
        let mut host = host.borrow_mut();
        let reply = match path.as_str() {
            "/ops" => serde_json::json!({ "status": 200, "json": host.since() }),
            // The worker was stopped, and another one draws the cards there
            // are by now.
            _ if host.nonce == 7 => {
                *host = Cards::drawn(8, &["card:0", "card:1"])?;
                host.fired(&body)?
            }
            _ => host.fired(&body)?,
        };
        js_sys::JSON::parse(&reply.to_string())
    };
    let transport = wasm_bindgen::closure::Closure::<
        dyn FnMut(String, JsValue) -> Result<JsValue, JsValue>,
    >::new(answer);
    let said = Posted::default();
    let heard = said.clone();
    let say = wasm_bindgen::closure::Closure::<dyn FnMut(JsValue)>::new(move |text: JsValue| {
        if let Some(text) = text.as_string().filter(|text| !text.is_empty()) {
            heard.borrow_mut().push(serde_json::Value::String(text));
        }
    });
    let page = connect_page(
        &root,
        transport.as_ref().unchecked_ref(),
        say.as_ref().unchecked_ref(),
    );
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    let input = |at: u32| -> Result<HtmlInputElement, JsValue> {
        let inputs = root.query_selector_all("input")?;
        inputs
            .get(at)
            .ok_or("an input")?
            .dyn_into()
            .map_err(Into::into)
    };
    let (first, second) = (input(0)?, input(1)?);
    for (card, title) in [(&first, "one"), (&second, "two")] {
        card.set_value(title);
        card.dispatch_event(&plain("change"))?;
    }
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    assert_eq!(cards.borrow().invoked, Vec::<String>::new());
    assert_eq!(cards.borrow().refused, 2, "each is refused");
    assert_eq!(said.borrow().len(), 2, "and said: {:?}", said.borrow());

    // An element of the stream before, off the page.
    assert!(!second.is_connected());
    second.set_value("two");
    second.dispatch_event(&plain("change"))?;
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    assert_eq!(cards.borrow().invoked, Vec::<String>::new());

    // The page goes on, on the stream there is now.
    let shown = input(1)?;
    shown.set_value("mine");
    shown.dispatch_event(&plain("change"))?;
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    let invoked = cards.borrow().invoked.clone();
    assert_eq!(invoked.len(), 1, "{invoked:?}");
    assert!(
        invoked[0].contains("card:1") && invoked[0].contains("mine"),
        "{invoked:?}"
    );
    root.remove();
    Ok(())
}

/// An answer to a change of a focused text input is applied only while
/// the input still holds what was sent: what was typed after the event,
/// before its answer, is the person's and stays. Holding what was sent,
/// it is set as the answer says.
#[wasm_bindgen_test]
fn it_keeps_what_was_typed_after_an_event_its_answer_would_overwrite() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(two_controls())?;
    let input: HtmlInputElement = page.at("input:not([type])")?.dyn_into()?;
    input.focus()?;
    input.set_value("abc");
    input.dispatch_event(&plain("change"))?;
    input.set_value("abcd");
    page.apply(serde_json::json!([{ "Set": { "id": 0, "node": title_of("abc") } }]))?;
    assert_eq!(input.value(), "abcd", "typed after the event: kept");
    // Holding what it sent, the answer sets it, focused as it is.
    input.set_value("xyz");
    input.dispatch_event(&plain("change"))?;
    page.apply(serde_json::json!([{ "Set": { "id": 0, "node": title_of("Xyz") } }]))?;
    assert_eq!(input.value(), "Xyz", "the answer, as the data says");
    Ok(())
}

/// A stream that starts over and draws what stands there keeps it: what
/// someone is typing, their focus, and what the page set. Its events go by
/// their new numbers. Where it draws something else beside, that alone is set.
#[wasm_bindgen_test]
fn it_keeps_the_page_where_a_stream_starts_over_with_the_same() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let drawn = |label: &str, first: u32, binding: u32| {
        serde_json::json!([
            { "Begin": { "version": 5 } },
            { "Create": { "id": first, "node": element("p", serde_json::json!([])) } },
            { "Create": { "id": first + 1, "node": { "Text": label } } },
            { "Place": { "id": first + 1, "parent": first, "before": null } },
            { "Create": { "id": first + 2, "node":
                bound("input", serde_json::json!([["value", "x"]]), binding, "Value") } },
            { "Place": { "id": first + 2, "parent": first, "before": null } },
            { "Place": { "id": first, "parent": null, "before": null } },
        ])
    };
    let drawn = |label: &str, first: u32, binding: u32| {
        let mut ops = drawn(label, first, binding);
        ops[1]["Create"]["row"] = "a".into();
        ops
    };
    page.apply(drawn("one", 0, 1))?;
    let input: HtmlInputElement = page.at("input")?.dyn_into()?;
    input.focus()?;
    input.set_value("half");
    input.set_attribute("data-own", "1")?;

    page.apply(drawn("one", 7, 9))?;
    assert!(page.at("input")?.is_same_node(Some(&input)));
    assert_eq!(input.value(), "half");
    assert!(input.has_attribute("data-own"));
    let active = web_sys::window().and_then(|window| window.document());
    let active = active.and_then(|document| document.active_element());
    assert!(active.is_some_and(|active| active.is_same_node(Some(&input))));
    input.dispatch_event(&plain("change"))?;
    let fired = page.fired.borrow().clone();
    assert_eq!(fired.len(), 1, "one listener, the new one: {fired:?}");
    assert_eq!(fired[0]["binding"], 9);
    page.apply(serde_json::json!([{ "Set": { "id": 8, "node": { "Text": "uno" } } }]))?;
    assert_eq!(page.at("p")?.text_content().as_deref(), Some("uno"));

    input.set_value("more");
    page.apply(drawn("two", 0, 1))?;
    assert!(page.at("input")?.is_same_node(Some(&input)));
    assert!(focused_on(&input)?);
    assert_eq!(input.value(), "more");
    assert_eq!(page.at("p")?.text_content().as_deref(), Some("two"));
    page.apply(serde_json::json!([{ "Begin": { "version": 5 } }]))?;
    assert!(page.at("p").is_err(), "a stream that draws nothing");
    Ok(())
}

/// What someone typed for a card stays with that card where the stream starts
/// over, whatever became of the others, or is gone: never does it become
/// another card's, though every card is drawn alike. A card whose title
/// changed shows it, as it does on a running page.
#[cfg(feature = "wire")]
#[wasm_bindgen_test]
fn it_keeps_what_was_typed_for_the_same_row_alone() -> Result<(), JsValue> {
    let two = [("card:1", ""), ("card:2", "")];
    for (before, after, kept) in [
        (&two[..], &two[..], true),
        // Rows stand in the order of their keys, however they are given.
        (&two, &[("card:2", ""), ("card:1", "")], true),
        (&[("card:1", "")], &[("card:9", "")], false),
        (&two, &[("card:2", ""), ("card:3", "")], false),
        (&two, &[("card:0", ""), ("card:1", "")], true),
        (&two, &[("card:1", "")], true),
        (&two, &[("card:2", "")], false),
        (&two, &[("card:1", ""), ("card:2", "b")], true),
        (
            &[("card:1", "a"), ("card:2", "b")],
            &[("card:1", "b"), ("card:2", "a")],
            false,
        ),
    ] {
        let page = Applied::new()?;
        page.apply(Cards::titled(7, before)?.ops)?;
        let typed: HtmlInputElement = page.at("input")?.dyn_into()?;
        typed.set_value("half");
        let mut host = Cards::titled(8, after)?;
        page.apply(host.ops.clone())?;
        let held = typed.is_connected() && typed.value() == "half";
        assert_eq!(held, kept, "{before:?} then {after:?}");
        let titles: Vec<_> = after.iter().map(|(_, title)| *title).collect();
        let inputs = page.root.query_selector_all("input")?;
        for at in 0..inputs.length() {
            let input: HtmlInputElement = inputs.get(at).ok_or("an input")?.dyn_into()?;
            if input.value() == "half" {
                input.dispatch_event(&plain("change"))?;
            } else {
                assert!(titles.contains(&input.value().as_str()), "{after:?}");
            }
        }
        for fired in page.take_fired() {
            host.fired(&serde_json::json!({ "nonce": "8", "fired": fired }))?;
        }
        let expected: &[&str] = match kept {
            true => &["(:card/rename! {:card card:1 :title \"half\"})"],
            false => &[],
        };
        assert_eq!(host.invoked, expected, "{before:?} then {after:?}");
    }
    Ok(())
}

/// The same row drawn the same by a view written again may post another
/// command, or name another record in it: the page is drawn anew, and nothing
/// typed for the one is posted by the other.
#[cfg(feature = "wire")]
#[wasm_bindgen_test]
fn it_keeps_nothing_typed_for_another_command() -> Result<(), JsValue> {
    let team = RENAMED
        .replace(
            "(view/html",
            "(concept :card/team :the xyz.card/team :as entity)\n(view/html",
        )
        .replace("(?item =", "(?c :card/team ?team)\n(?item =")
        .replace("{:card ?c", "{:card ?team");
    let noted = RENAMED
        .replace(":card/rename", ":card/note")
        .replace("xyz.card/rename", "xyz.card/note");
    assert!(team.contains("?team") && noted.contains(":card/note!"));
    for (before, after, kept) in [
        ((RENAMED, "team:1"), (RENAMED, "team:2"), true),
        ((RENAMED, "team:1"), (noted.as_str(), "team:1"), false),
        ((team.as_str(), "team:1"), (team.as_str(), "team:1"), true),
        ((team.as_str(), "team:1"), (team.as_str(), "team:2"), false),
    ] {
        let cards = [("card:1", "")];
        let page = Applied::new()?;
        page.apply(Cards::viewed(7, before.0, before.1, &cards)?.ops)?;
        let typed: HtmlInputElement = page.at("input")?.dyn_into()?;
        let html = page.html();
        typed.set_value("half");
        page.apply(Cards::viewed(8, after.0, after.1, &cards)?.ops)?;
        assert_eq!(page.html(), html, "drawn the same");
        assert_eq!(typed.is_connected(), kept, "{before:?} then {after:?}");
        let shown: HtmlInputElement = page.at("input")?.dyn_into()?;
        assert_eq!(shown.value(), if kept { "half" } else { "" });
    }
    Ok(())
}

/// A control with no event of its own, as one of a form's, is told apart by its
/// row alone.
#[wasm_bindgen_test]
fn it_keeps_what_a_control_without_an_event_holds_for_its_row_alone() -> Result<(), JsValue> {
    let drawn = |row: &str| {
        serde_json::json!([
            { "Begin": { "version": 5 } },
            { "Create": { "id": 0, "node": element("p", serde_json::json!([])), "row": row } },
            { "Create": { "id": 1, "node": element("input", serde_json::json!([])) } },
            { "Place": { "id": 1, "parent": 0, "before": null } },
            { "Place": { "id": 0, "parent": null, "before": null } },
        ])
    };
    for (after, held) in [("a", "half"), ("b", "")] {
        let page = Applied::new()?;
        page.apply(drawn("a"))?;
        let typed: HtmlInputElement = page.at("input")?.dyn_into()?;
        typed.set_value("half");
        page.apply(drawn(after))?;
        let shown: HtmlInputElement = page.at("input")?.dyn_into()?;
        assert_eq!(shown.value(), held, "a, then {after}");
    }
    Ok(())
}

/// A host that doesn't say its rows, or what an event posts, tells nobody
/// whose the text is: the page is drawn anew.
#[cfg(feature = "wire")]
#[wasm_bindgen_test]
fn it_keeps_nothing_of_a_stream_that_does_not_say_whose_it_is() -> Result<(), JsValue> {
    let drawn = Cards::drawn(7, &["card:1"])?.ops;
    for unsaid in ["row", "command"] {
        let mut ops = drawn.clone();
        for op in ops.as_array_mut().ok_or("ops")? {
            let Some(create) = op.get_mut("Create").and_then(|op| op.as_object_mut()) else {
                continue;
            };
            if unsaid == "row" {
                create.remove("row");
            }
            let events = create["node"]["Element"]["events"].as_array_mut();
            for event in events.into_iter().flatten().filter(|_| unsaid == "command") {
                event.as_object_mut().ok_or("an event")?.remove("command");
            }
        }
        assert_ne!(ops, drawn, "{unsaid}");
        let page = Applied::new()?;
        page.apply(ops.clone())?;
        let typed: HtmlInputElement = page.at("input")?.dyn_into()?;
        typed.set_value("half");
        page.apply(ops)?;
        assert!(!typed.is_connected(), "{unsaid}");
        let drawn: HtmlInputElement = page.at("input")?.dyn_into()?;
        assert_eq!(drawn.value(), "");
    }
    Ok(())
}

/// An event the restarted host refuses leaves nothing on a kept page that looks
/// saved: the control shows what the stream draws, one whose event another
/// element hears too. What nobody sent yet, and what was typed after an event,
/// stays.
#[wasm_bindgen_test]
fn it_takes_back_what_a_refused_event_left_on_a_kept_page() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let drawn = |first: u32| {
        let box_of = |events: bool| match events {
            true => bound(
                "input",
                serde_json::json!([["type", "checkbox"], ["checked", null]]),
                first,
                "Checked",
            ),
            false => element("input", serde_json::json!([["type", "checkbox"]])),
        };
        let select = bound(
            "select",
            serde_json::json!([["value", "b"]]),
            first + 1,
            "Value",
        );
        let mut ops = vec![serde_json::json!({ "Begin": { "version": 5 } })];
        let mut put = |at: u32, parent: Option<u32>, node: serde_json::Value| {
            let id = first + at;
            let row = parent.is_none().then(|| format!("row {at}"));
            ops.push(serde_json::json!({ "Create": { "id": id, "node": node, "row": row } }));
            let parent = parent.map(|parent| first + parent);
            ops.push(
                serde_json::json!({ "Place": { "id": id, "parent": parent, "before": null } }),
            );
        };
        put(0, None, box_of(true));
        put(
            1,
            None,
            bound("p", serde_json::json!([]), first + 2, "Checked"),
        );
        put(2, Some(1), box_of(false));
        put(3, None, select);
        put(
            4,
            Some(3),
            element("option", serde_json::json!([["value", "a"]])),
        );
        put(
            5,
            Some(3),
            element("option", serde_json::json!([["value", "b"]])),
        );
        put(6, None, title_of("saved"));
        put(7, None, title_of("saved"));
        put(8, None, title_of("saved"));
        serde_json::Value::from(ops)
    };
    page.apply(drawn(0))?;
    let ticked: HtmlInputElement = page.at("input[type=checkbox]")?.dyn_into()?;
    let within: HtmlInputElement = page.at("p input")?.dyn_into()?;
    let chosen: web_sys::HtmlSelectElement = page.at("select")?.dyn_into()?;
    let titles = page.root.query_selector_all("input:not([type])")?;
    let title = |at: u32| -> Result<HtmlInputElement, JsValue> {
        titles
            .get(at)
            .ok_or("a title")?
            .dyn_into()
            .map_err(Into::into)
    };
    let (sent, typed_on, unsent) = (title(0)?, title(1)?, title(2)?);

    for control in [&ticked, &within] {
        control.set_checked(true);
        control.dispatch_event(&plain("change"))?;
    }
    chosen.set_value("a");
    chosen.dispatch_event(&plain("change"))?;
    for control in [&sent, &typed_on] {
        control.focus()?;
        control.set_value("new");
        control.dispatch_event(&plain("change"))?;
    }
    typed_on.set_value("newer");
    unsent.set_value("half");

    page.apply(drawn(20))?;
    assert!(ticked.is_connected(), "the page is kept");
    assert!(!ticked.checked(), "a tick");
    assert!(!within.checked(), "a tick heard by what holds it");
    assert_eq!(chosen.value(), "b", "a choice");
    assert_eq!(sent.value(), "saved", "a title");
    assert_eq!(typed_on.value(), "newer", "typed after the event");
    assert_eq!(unsent.value(), "half", "not sent yet");
    Ok(())
}

/// The stream `nonce` of `controls`, a row for each, answered with `status`.
fn told(status: u16, nonce: &str, controls: &[serde_json::Value]) -> serde_json::Value {
    let mut ops = vec![serde_json::json!({ "Begin": { "version": 5 } })];
    for (id, node) in controls.iter().enumerate() {
        let row = id.to_string();
        ops.push(serde_json::json!({ "Create": { "id": id, "node": node, "row": row } }));
        ops.push(serde_json::json!({ "Place": { "id": id, "parent": null, "before": null } }));
    }
    let since = serde_json::json!({ "nonce": nonce, "from": 0, "ops": ops });
    match status {
        409 => serde_json::json!({ "status": 409, "json": { "refused": "no", "since": since } }),
        status => serde_json::json!({ "status": status, "json": since }),
    }
}

/// Each of two waiting events is refused with the whole of the stream there is
/// now. What someone changed after the first refusal is of that stream, is
/// sent, and stays: the second refusal tells nothing new.
#[wasm_bindgen_test]
async fn it_leaves_an_event_of_this_stream_when_an_older_one_is_refused() -> Result<(), JsValue> {
    let (_, root) = mount_root()?;
    let controls = [title_of("old")];
    let mut late = told(409, "8", &controls);
    late["wait"] = 200.into();
    let kept = serde_json::json!({ "status": 200, "json": { "nonce": "8", "from": 3, "ops": [
        { "Set": { "id": 0, "node": title_of("third") } }
    ] } });
    let replies = serde_json::json!([
        told(200, "7", &controls),
        told(409, "8", &controls),
        late,
        kept,
    ]);
    let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
    let say = js_sys::Function::new_no_args("");
    let page = connect_page(&root, &host.transport(), &say);
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    let title: HtmlInputElement = root.query_selector("input")?.ok_or("a title")?.dyn_into()?;
    title.focus()?;
    for typed in ["first", "second"] {
        title.set_value(typed);
        title.dispatch_event(&plain("change"))?;
    }
    wasm_bindgen_futures::JsFuture::from(pause(100)).await?;
    title.set_value("third");
    title.dispatch_event(&plain("change"))?;
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    let posted: serde_json::Value = serde_json::from_str(&host.posted()).map_err(failed)?;
    let nonces: Vec<_> = (1..4).map(|at| posted[at][1]["nonce"].clone()).collect();
    assert_eq!(nonces, ["7", "7", "8"], "{posted}");
    assert_eq!(posted[3][1]["fired"]["data"][0]["Text"], "third");
    assert!(title.is_connected());
    assert_eq!(title.value(), "third");
    root.remove();
    Ok(())
}

/// An event whose answer was lost may have been done, and the page doesn't show
/// it. Done again, it goes without what it posts, so that a new host refuses it
/// and `move up` isn't done twice. That holds for that one alone, and not for a
/// text, which says what it wants whatever stands; and it ends once the page
/// hears from a host.
#[wasm_bindgen_test]
async fn it_does_not_repeat_what_may_have_been_done() -> Result<(), JsValue> {
    let button = |binding: u32, command: &str, reads: serde_json::Value| {
        let mut node = bound("button", serde_json::json!([]), binding, "Value");
        node["Element"]["events"][0]["command"] = command.into();
        node["Element"]["events"][0]["reads"] = reads;
        node
    };
    let controls = [
        button(3, "move a up", serde_json::json!([])),
        // What the page knows and the person didn't enter says no more.
        button(4, "move b up", serde_json::json!(["Time", "Key"])),
        title_of(""),
    ];
    let failed_answers = [
        serde_json::json!({ "fails": "the worker stopped" }),
        serde_json::json!({ "status": 500, "json": "the worker stopped" }),
    ];
    for lost in failed_answers {
        let (_, root) = mount_root()?;
        let replies = serde_json::json!([
            told(200, "7", &controls),
            lost,
            lost,
            lost,
            lost,
            lost,
            lost,
            told(409, "8", &controls),
            told(200, "9", &controls),
        ]);
        let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
        let say = js_sys::Function::new_no_args("");
        let page = connect_page(&root, &host.transport(), &say);
        wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
        for (at, text) in [
            ("button", ""),
            ("button + button", ""),
            ("button", ""),
            ("button + button", ""),
            ("input", "a title"),
            ("input", "a title"),
            ("button", ""),
            // The page was told how things are.
            ("button", ""),
        ] {
            let control = root.query_selector(at)?.ok_or("a control")?;
            if let Some(input) = control.dyn_ref::<HtmlInputElement>() {
                input.set_value(text);
            }
            control.dispatch_event(&plain("change"))?;
            wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
        }
        let posted: Vec<serde_json::Value> =
            serde_json::from_str(&host.posted()).map_err(failed)?;
        let commands: Vec<_> = posted[1..]
            .iter()
            .map(|each| each[1]["fired"]["command"].as_str().unwrap_or("none"))
            .collect();
        assert_eq!(
            commands,
            [
                "move a up",
                "move b up",
                "none",
                "none",
                "a command",
                "a command",
                "none",
                "move a up",
            ]
        );
        root.remove();
    }
    Ok(())
}

/// A request that fails, or an answer that is an error, saved nothing for all
/// the page knows: a tick doesn't stay when the next stream says it isn't so.
#[wasm_bindgen_test]
async fn it_takes_back_a_tick_whose_request_came_to_nothing() -> Result<(), JsValue> {
    for came in [
        serde_json::json!({ "fails": "the worker stopped" }),
        serde_json::json!({ "status": 500, "json": "it broke" }),
    ] {
        let (_, root) = mount_root()?;
        let tick = bound(
            "input",
            serde_json::json!([["type", "checkbox"]]),
            1,
            "Checked",
        );
        let controls = [tick, title_of("old")];
        let replies =
            serde_json::json!([told(200, "7", &controls), came, told(200, "8", &controls)]);
        let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
        let say = js_sys::Function::new_no_args("");
        let page = connect_page(&root, &host.transport(), &say);
        wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
        let ticked = root.query_selector("[type=checkbox]")?.ok_or("a box")?;
        let ticked: HtmlInputElement = ticked.dyn_into()?;
        let title = root.query_selector("input:not([type])")?.ok_or("a title")?;
        let title: HtmlInputElement = title.dyn_into()?;
        ticked.set_checked(true);
        ticked.dispatch_event(&plain("change"))?;
        title.set_value("half");
        wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
        assert!(ticked.is_connected(), "{came}");
        assert!(!ticked.checked(), "{came}");
        assert_eq!(title.value(), "half", "{came}");
        root.remove();
    }
    Ok(())
}

/// Once the host said what a control holds, an event of it from before is
/// settled: the same text typed again and not sent yet is the person's.
#[wasm_bindgen_test]
async fn it_keeps_text_typed_again_after_the_host_said_what_is_held() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(told(200, "7", &[title_of("old")])["json"]["ops"].clone())?;
    let title: HtmlInputElement = page.at("input")?.dyn_into()?;
    title.set_value("mine");
    title.dispatch_event(&plain("change"))?;
    wasm_bindgen_futures::JsFuture::from(pause(0)).await?;
    page.apply(serde_json::json!([{ "Set": { "id": 0, "node": title_of("theirs") } }]))?;
    assert_eq!(title.value(), "theirs");
    title.set_value("mine");
    page.apply(told(200, "8", &[title_of("theirs")])["json"]["ops"].clone())?;
    assert!(title.is_connected());
    assert_eq!(title.value(), "mine");
    Ok(())
}

/// The same where the event was answered with that `Set`, over a host's
/// answers: it is settled, and the same text typed again is not of it.
#[wasm_bindgen_test]
async fn it_keeps_text_typed_again_after_its_event_was_answered() -> Result<(), JsValue> {
    let (_, root) = mount_root()?;
    let theirs = [title_of("theirs")];
    let replies = serde_json::json!([
        told(200, "7", &[title_of("old")]),
        { "status": 200, "json": { "nonce": "7", "from": 3, "ops": [
            { "Set": { "id": 0, "node": title_of("theirs") } }
        ] } },
        told(200, "8", &theirs),
    ]);
    let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
    let say = js_sys::Function::new_no_args("");
    let page = connect_page(&root, &host.transport(), &say);
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    let title: HtmlInputElement = root.query_selector("input")?.ok_or("a title")?.dyn_into()?;
    title.set_value("mine");
    title.dispatch_event(&plain("change"))?;
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    assert_eq!(title.value(), "theirs");
    title.set_value("mine");
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    assert!(title.is_connected());
    assert_eq!(title.value(), "mine");
    root.remove();
    Ok(())
}

/// Two events that hold the same text, the first refused by another stream and
/// the second saved: the text stays, since the second still waited for it.
#[wasm_bindgen_test]
async fn it_keeps_text_that_a_later_event_still_sends() -> Result<(), JsValue> {
    let (_, root) = mount_root()?;
    let replies = serde_json::json!([
        told(200, "7", &[title_of("old")]),
        told(409, "8", &[title_of("old")]),
        { "status": 200, "json": { "nonce": "8", "from": 3, "ops": [
            { "Set": { "id": 0, "node": title_of("new") } }
        ] } },
    ]);
    let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
    let say = js_sys::Function::new_no_args("");
    let page = connect_page(&root, &host.transport(), &say);
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    let title: HtmlInputElement = root.query_selector("input")?.ok_or("a title")?.dyn_into()?;
    title.focus()?;
    title.set_value("new");
    title.dispatch_event(&plain("change"))?;
    title.dispatch_event(&plain("change"))?;
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    assert_eq!(title.value(), "new");
    root.remove();
    Ok(())
}

/// A choice among radios that is refused gives back the one it took away.
#[wasm_bindgen_test]
fn it_gives_back_the_radio_that_a_refused_choice_took_away() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let radio = |of: &str, checked: bool| {
        let mut attributes = vec![
            serde_json::json!(["type", "radio"]),
            serde_json::json!(["name", of]),
        ];
        attributes.extend(checked.then(|| serde_json::json!(["checked", ""])));
        bound("input", attributes.into(), 1, "Checked")
    };
    let controls = [
        radio("one", true),
        radio("one", false),
        radio("other", true),
        radio("other", false),
    ];
    page.apply(told(200, "7", &controls)["json"]["ops"].clone())?;
    let all = page.root.query_selector_all("input")?;
    let at = |at: u32| -> Result<HtmlInputElement, JsValue> {
        all.get(at).ok_or("a radio")?.dyn_into().map_err(Into::into)
    };
    at(1)?.set_checked(true);
    at(1)?.dispatch_event(&plain("change"))?;
    // Chosen, and not sent yet.
    at(3)?.set_checked(true);
    page.apply(told(200, "8", &controls)["json"]["ops"].clone())?;
    let mut checked = Vec::new();
    for each in 0..4 {
        checked.push(at(each)?.checked());
    }
    assert!(at(0)?.is_connected());
    assert_eq!(checked, [true, false, false, true]);
    Ok(())
}

/// The stream `nonce` of a row for each of `rows`, a title of `value` in it,
/// and between them what is no row's.
fn listed(rows: &[(&str, &str)]) -> serde_json::Value {
    let list = element("ul", serde_json::json!([]));
    let mut ops = vec![
        serde_json::json!({ "Begin": { "version": 5 } }),
        serde_json::json!({ "Create": { "id": 100, "node": list, "row": "list" } }),
        serde_json::json!({ "Create": { "id": 101, "node": { "Text": rows.len().to_string() } } }),
        serde_json::json!({ "Place": { "id": 101, "parent": 100, "before": null } }),
        serde_json::json!({ "Place": { "id": 100, "parent": null, "before": null } }),
    ];
    for (id, (row, value)) in rows.iter().enumerate() {
        ops.push(
            serde_json::json!({ "Create": { "id": id, "node": title_of(value), "row": row } }),
        );
        ops.push(serde_json::json!({ "Place": { "id": id, "parent": 100, "before": null } }));
    }
    ops.into()
}

/// Rows that go, come, change and change places leave the others as they are:
/// the one someone is typing in keeps its text, selection and focus, wherever
/// it stands, and the page ends as the stream draws it, what an element put
/// there itself aside.
#[wasm_bindgen_test]
fn it_leaves_the_rows_that_did_not_change() -> Result<(), JsValue> {
    let before = [("a", ""), ("b", ""), ("c", ""), ("d", "")];
    for after in [
        vec![("a", ""), ("b", ""), ("c", ""), ("d", "")],
        vec![("b", "")],
        vec![("d", ""), ("c", ""), ("b", ""), ("a", "")],
        vec![("b", ""), ("a", "new"), ("e", "")],
        vec![("e", ""), ("f", ""), ("c", ""), ("b", "")],
        vec![("d", ""), ("b", ""), ("e", ""), ("a", "")],
        vec![("a", ""), ("c", "")],
        vec![],
    ] {
        let page = Applied::new()?;
        page.apply(listed(&before))?;
        let own = page
            .root
            .owner_document()
            .ok_or("a document")?
            .create_element("i")?;
        page.at("ul")?
            .insert_before(&own, page.at("ul")?.last_child().as_ref())?;
        let typing: HtmlInputElement = page.at("input:nth-of-type(2)")?.dyn_into()?;
        typing.focus()?;
        typing.set_value("half");
        typing.set_selection_range(1, 3)?;
        page.apply(listed(&after))?;

        let inputs = page.root.query_selector_all("input")?;
        let mut shown = Vec::new();
        for at in 0..inputs.length() {
            let input: HtmlInputElement = inputs.get(at).ok_or("an input")?.dyn_into()?;
            shown.push(input.value());
        }
        let drawn: Vec<_> = after
            .iter()
            .map(|(row, value)| if *row == "b" { "half" } else { *value })
            .collect();
        assert_eq!(shown, drawn, "{after:?}");
        let text = page
            .at("ul")?
            .first_child()
            .and_then(|text| text.text_content());
        assert_eq!(text, Some(after.len().to_string()), "{after:?}");
        assert!(own.is_connected(), "{after:?}");
        let stands = after.iter().position(|(row, _)| *row == "b");
        assert_eq!(typing.is_connected(), stands.is_some(), "{after:?}");
        if let Some(at) = stands {
            assert!(focused_on(&typing)?, "{after:?}");
            assert_eq!(typing.selection_start()?, Some(1), "{after:?}");
            assert_eq!(typing.selection_end()?, Some(3), "{after:?}");
            let stands = inputs.get(at as u32).ok_or("an input")?;
            assert!(typing.is_same_node(Some(&stands)), "{after:?}");
            // Its event is the new stream's, and it hears it once.
            typing.dispatch_event(&plain("change"))?;
            assert_eq!(page.take_fired().len(), 1, "{after:?}");
        }
        // Applied again, nothing is made or moved.
        let html = page.html();
        page.apply(listed(&after))?;
        assert_eq!(page.html(), html);
    }
    Ok(())
}

/// Rows that stand directly under the root are kept alike, on what stands for
/// the root too: the one being typed in is not moved, nor does it lose focus.
#[wasm_bindgen_test]
fn it_leaves_the_rows_under_a_root_that_something_stands_for() -> Result<(), JsValue> {
    let drawn = |rows: &[&str]| {
        let mut ops = vec![serde_json::json!({ "Begin": { "version": 5 } })];
        for (id, row) in rows.iter().enumerate() {
            let node = title_of("");
            ops.push(serde_json::json!({ "Create": { "id": id, "node": node, "row": row } }));
            ops.push(serde_json::json!({ "Place": { "id": id, "parent": null, "before": null } }));
        }
        serde_json::Value::from(ops)
    };
    for given in [|root: &Element| JsValue::from(root.clone()), stand_in] {
        let page = Applied::on(given)?;
        page.apply(drawn(&["a", "b", "c"]))?;
        let typing: HtmlInputElement = page.at("input:nth-of-type(2)")?.dyn_into()?;
        typing.focus()?;
        typing.set_value("half");
        let left = std::rc::Rc::new(std::cell::Cell::new(0));
        let count = left.clone();
        let blurred = wasm_bindgen::closure::Closure::<dyn FnMut()>::new(move || {
            count.set(count.get() + 1);
        });
        typing.add_event_listener_with_callback("blur", blurred.as_ref().unchecked_ref())?;
        for (rows, at) in [
            (&["a", "b", "c"][..], 2),
            (&["c", "d", "b", "a"], 3),
            (&["b"], 1),
            (&["b", "a"], 1),
        ] {
            page.apply(drawn(rows))?;
            let stands = page.at(&format!("input:nth-of-type({at})"))?;
            assert!(typing.is_same_node(Some(&stands)), "{rows:?}");
            assert!(focused_on(&typing)?, "{rows:?}");
            assert_eq!(typing.value(), "half");
            assert_eq!(page.root.child_element_count() as usize, rows.len());
        }
        assert_eq!(left.get(), 0, "never moved");
    }
    Ok(())
}

/// A field of another name is another field: where a view written again has its
/// fields the other way round, what was typed in one isn't the other's. A box
/// that says no value keeps the browser's own.
#[wasm_bindgen_test]
fn it_gives_no_field_what_was_typed_in_another() -> Result<(), JsValue> {
    let field = |attribute: &str, says: &str| {
        element(
            "input",
            serde_json::json!([[attribute, says], ["value", ""]]),
        )
    };
    let drawn = |fields: [serde_json::Value; 2]| {
        let form = element("form", serde_json::json!([]));
        let [one, two] = fields;
        serde_json::json!([
            { "Begin": { "version": 5 } },
            { "Create": { "id": 0, "node": form, "row": "a" } },
            { "Create": { "id": 1, "node": one } },
            { "Place": { "id": 1, "parent": 0, "before": null } },
            { "Create": { "id": 2, "node": two } },
            { "Place": { "id": 2, "parent": 0, "before": null } },
            { "Place": { "id": 0, "parent": null, "before": null } },
        ])
    };
    for (attribute, one, two) in [
        ("name", "one", "two"),
        ("id", "one", "two"),
        ("type", "email", "url"),
    ] {
        let page = Applied::new()?;
        page.apply(drawn([field(attribute, one), field(attribute, two)]))?;
        let typed: HtmlInputElement = page.at("input")?.dyn_into()?;
        typed.set_value("half");
        typed.focus()?;
        page.apply(drawn([field(attribute, one), field(attribute, two)]))?;
        assert!(
            typed.is_connected() && typed.value() == "half",
            "{attribute}"
        );
        page.apply(drawn([field(attribute, two), field(attribute, one)]))?;
        for at in [one, two] {
            let input: HtmlInputElement = page.at(&format!("[{attribute}={at}]"))?.dyn_into()?;
            assert_eq!(input.value(), "", "{attribute} {at}");
        }
    }
    Ok(())
}

/// Options that say other things in their places, as where a view was written
/// again, never leave a select on one that nobody chose.
#[wasm_bindgen_test]
async fn it_shows_no_choice_that_nobody_made() -> Result<(), JsValue> {
    let drawn = |nonce: &str, value: Option<&str>, options: &[&str]| {
        let held = value.map_or(serde_json::json!([]), |value| {
            serde_json::json!([["value", value]])
        });
        let mut told = told(
            200,
            nonce,
            &[title_of("t"), bound("select", held, 2, "Value")],
        );
        let ops = told["json"]["ops"].as_array_mut().expect("ops");
        for (id, says) in (2..).zip(options) {
            let option = element("option", serde_json::json!([["value", says]]));
            ops.push(serde_json::json!({ "Create": { "id": id, "node": option } }));
            ops.push(serde_json::json!({ "Place": { "id": id, "parent": 1, "before": null } }));
        }
        told
    };
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Does {
        Nothing,
        Focuses,
        /// Focuses it and chooses, sending nothing.
        Chooses,
        /// Chooses, and its event waits.
        Sends,
    }
    use Does::*;
    let (a, none) = (Some("a"), None);
    for (says, before, after, does, shows) in [
        (a, &["a", "b"][..], &["b", "a"][..], Nothing, "a"),
        (a, &["a", "b"], &["b", "a"], Focuses, "a"),
        (a, &["a", "b", "c"], &["x", "a", "b"], Focuses, "a"),
        (a, &["a", "b", "c"], &["x", "a", "b"], Chooses, "b"),
        (a, &["a", "b", "c"], &["x", "a", "b"], Sends, "b"),
        // The choice is gone: it is what the host says.
        (a, &["a", "b", "c"], &["x", "a", "y"], Chooses, "a"),
        (a, &["a", "b", "c"], &["x", "a", "y"], Sends, "a"),
        // The host says none, so the choice is the person's alone.
        (none, &["a", "b"], &["b", "a"], Nothing, "a"),
        (none, &["a", "b", "c"], &["b", "c", "a"], Chooses, "b"),
    ] {
        let (_, root) = mount_root()?;
        let mut last = drawn("8", says, after);
        last["wait"] = 50.into();
        let replies = serde_json::json!([drawn("7", says, before), drawn("8", says, after), last]);
        let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
        let say = js_sys::Function::new_no_args("");
        let page = connect_page(&root, &host.transport(), &say);
        wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
        let title = root.query_selector("input")?.ok_or("a title")?;
        let select = root.query_selector("select")?.ok_or("a select")?;
        title.dispatch_event(&plain("change"))?;
        if matches!(does, Focuses | Chooses) {
            select
                .dyn_ref::<web_sys::HtmlElement>()
                .ok_or("html")?
                .focus()?;
        }
        if matches!(does, Chooses | Sends) {
            js_sys::Reflect::set(&select, &"value".into(), &"b".into())?;
        }
        if does == Sends {
            select.dispatch_event(&plain("change"))?;
        }
        // The title's answer is the new stream, which the choice still waits in.
        wasm_bindgen_futures::JsFuture::from(pause(20)).await?;
        let shown = js_sys::Reflect::get(&select, &"value".into())?;
        assert!(select.is_connected());
        assert_eq!(shown, shows, "{says:?} {before:?} {after:?} {does:?}");
        wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
        root.remove();
    }
    Ok(())
}

/// A choice that sends nothing by itself, as one in a form not sent yet, stays
/// over a stream that draws the same.
#[wasm_bindgen_test]
fn it_keeps_a_choice_that_was_not_sent() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let drawn = || {
        let select = element("select", serde_json::json!([["value", "x"]]));
        let mut ops = vec![
            serde_json::json!({ "Begin": { "version": 5 } }),
            serde_json::json!({ "Create": { "id": 0, "node": select, "row": "a" } }),
        ];
        for (id, says) in [(1, "x"), (2, "y")] {
            let option = element("option", serde_json::json!([["value", says]]));
            ops.push(serde_json::json!({ "Create": { "id": id, "node": option } }));
            ops.push(serde_json::json!({ "Place": { "id": id, "parent": 0, "before": null } }));
        }
        ops.push(serde_json::json!({ "Place": { "id": 0, "parent": null, "before": null } }));
        serde_json::Value::from(ops)
    };
    page.apply(drawn())?;
    let select = page.at("select")?;
    js_sys::Reflect::set(&select, &"value".into(), &"y".into())?;
    page.apply(drawn())?;
    assert!(select.is_connected());
    assert_eq!(js_sys::Reflect::get(&select, &"value".into())?, "y");
    Ok(())
}

/// A control whose own event still waits keeps what it holds over a stream that
/// has another value for it, focused or not: that event is saved next, and the
/// page shows it.
#[wasm_bindgen_test]
async fn it_keeps_what_waits_over_what_another_wrote() -> Result<(), JsValue> {
    let choice = |value: &str| {
        let mut select = bound("select", serde_json::json!([["value", value]]), 2, "Value");
        select["Element"]["events"][0]["command"] = "choose".into();
        select
    };
    let drawn = |nonce: &str, title: &str, value: &str, options: &[&str]| {
        let mut told = told(200, nonce, &[title_of("a"), title_of(title), choice(value)]);
        let ops = told["json"]["ops"].as_array_mut().expect("ops");
        for (id, says) in (3..).zip(options) {
            let option = element("option", serde_json::json!([["value", says]]));
            ops.push(serde_json::json!({ "Create": { "id": id, "node": option } }));
            ops.push(serde_json::json!({ "Place": { "id": id, "parent": 2, "before": null } }));
        }
        told
    };
    let cases = [(true, false), (false, false), (true, true), (false, true)];
    for (focus, another) in cases {
        let (_, root) = mount_root()?;
        // The choices may have changed too, and are made anew then.
        let options: &[&str] = if another {
            &["w", "x", "y", "z"]
        } else {
            &["x", "y", "z"]
        };
        let from = 7 + 2 * options.len();
        let replies = serde_json::json!([
            drawn("7", "b", "x", &["x", "y", "z"]),
            drawn("8", "theirs", "z", options),
            // Late enough that the page is looked at before it comes.
            { "status": 200, "wait": 250, "json": { "nonce": "8", "from": from, "ops": [
                { "Set": { "id": 1, "node": title_of("mine") } }
            ] } },
            { "status": 200, "json": { "nonce": "8", "from": from + 1, "ops": [
                { "Set": { "id": 2, "node": choice("y") } }
            ] } },
        ]);
        let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
        let say = js_sys::Function::new_no_args("");
        let page = connect_page(&root, &host.transport(), &say);
        wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
        let inputs = root.query_selector_all("input")?;
        let first: HtmlInputElement = inputs.get(0).ok_or("a first")?.dyn_into()?;
        let second: HtmlInputElement = inputs.get(1).ok_or("a second")?.dyn_into()?;
        let select = root.query_selector("select")?.ok_or("a select")?;
        let chosen = || js_sys::Reflect::get(&select, &"value".into());
        first.dispatch_event(&plain("change"))?;
        if focus {
            second.focus()?;
        }
        second.set_value("mine");
        second.dispatch_event(&plain("change"))?;
        js_sys::Reflect::set(&select, &"value".into(), &"y".into())?;
        select.dispatch_event(&plain("change"))?;
        while serde_json::from_str::<Vec<serde_json::Value>>(&host.posted())
            .map_err(failed)?
            .len()
            < 3
        {
            wasm_bindgen_futures::JsFuture::from(pause(1)).await?;
        }
        assert_eq!(second.get_attribute("value").as_deref(), Some("theirs"));
        assert_eq!(second.value(), "mine", "{focus}: while it waits");
        assert_eq!(chosen()?, "y", "{focus}: while it waits");
        wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
        wasm_bindgen_futures::JsFuture::from(pause(0)).await?;
        assert_eq!(second.value(), "mine", "{focus}: saved");
        assert_eq!(chosen()?, "y", "{focus}: saved");
        root.remove();
    }
    Ok(())
}

/// Text whose event failed may be saved or not. It stays, over the next stream
/// too, and its control is marked until the host says it holds that text or the
/// person sends it again. A tick is put back, since it can be made again. The
/// event itself is never sent a second time.
#[wasm_bindgen_test]
async fn it_keeps_and_marks_text_that_may_not_have_been_saved() -> Result<(), JsValue> {
    let tick = || {
        bound(
            "input",
            serde_json::json!([["type", "checkbox"]]),
            2,
            "Checked",
        )
    };
    let set = |value: &str| {
        serde_json::json!({ "status": 200, "json": { "nonce": "8", "from": 5, "ops": [
            { "Set": { "id": 0, "node": title_of(value) } }
        ] } })
    };
    for (next, marked) in [
        // It was saved after all.
        (told(200, "8", &[title_of("mine"), tick()]), false),
        // It was not, or something else was saved since.
        (told(200, "8", &[title_of("old"), tick()]), true),
        (told(200, "8", &[title_of("theirs"), tick()]), true),
    ] {
        let (_, root) = mount_root()?;
        let replies = serde_json::json!([
            told(200, "7", &[title_of("old"), tick()]),
            { "fails": "the worker stopped" },
            { "fails": "the worker stopped" },
            next,
            set("mine"),
        ]);
        let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
        let said = std::rc::Rc::new(std::cell::RefCell::new(String::new()));
        let heard = said.clone();
        let say =
            wasm_bindgen::closure::Closure::<dyn FnMut(JsValue)>::new(move |text: JsValue| {
                *heard.borrow_mut() = text.as_string().unwrap_or_default();
            });
        let page = connect_page(&root, &host.transport(), say.as_ref().unchecked_ref());
        wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
        let title = root.query_selector("input:not([type])")?.ok_or("a title")?;
        let title: HtmlInputElement = title.dyn_into()?;
        let ticked = root.query_selector("[type=checkbox]")?.ok_or("a box")?;
        let ticked: HtmlInputElement = ticked.dyn_into()?;
        title.set_value("mine");
        title.dispatch_event(&plain("change"))?;
        ticked.set_checked(true);
        ticked.dispatch_event(&plain("change"))?;
        wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
        wasm_bindgen_futures::JsFuture::from(pause(0)).await?;
        assert!(
            said.borrow().starts_with("This may not have been saved."),
            "{}",
            said.borrow()
        );
        assert!(title.has_attribute("data-unsaved"));
        assert!(!ticked.checked() && !ticked.has_attribute("data-unsaved"));
        assert_eq!(ticked.value(), "on", "the browser's own");

        wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
        assert!(title.is_connected());
        assert_eq!(title.value(), "mine");
        assert_eq!(title.has_attribute("data-unsaved"), marked, "{next}");
        let posted: serde_json::Value = serde_json::from_str(&host.posted()).map_err(failed)?;
        assert_eq!(posted.as_array().map(Vec::len), Some(4), "nothing again");

        title.dispatch_event(&plain("change"))?;
        assert!(!title.has_attribute("data-unsaved"), "on its way again");
        wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
        assert_eq!(title.value(), "mine");
        assert!(!title.has_attribute("data-unsaved"), "saved");
        root.remove();
    }
    Ok(())
}

/// Text whose event is refused stays in its field and is marked, though someone
/// else's change of it comes before the refusal. A second edit takes its place,
/// and once it is saved the mark is gone. A tick that is refused is put back.
#[wasm_bindgen_test]
async fn it_keeps_and_marks_text_that_was_refused() -> Result<(), JsValue> {
    for focus in [true, false] {
        let page = Answered::new()?;
        page.apply(two_controls())?;
        let title: HtmlInputElement = page.at("input:not([type])")?.dyn_into()?;
        let ticked: HtmlInputElement = page.at("[type=checkbox]")?.dyn_into()?;
        let set =
            |value: &str| serde_json::json!([{ "Set": { "id": 0, "node": title_of(value) } }]);
        if focus {
            title.focus()?;
        }
        title.set_value("mine");
        title.dispatch_event(&plain("change"))?;
        page.apply(set("theirs"))?;
        assert_eq!(title.value(), "mine", "not judged yet");
        page.settle(false).await?;
        assert_eq!(title.value(), "mine");
        assert!(title.has_attribute("data-unsaved"));
        page.apply(set("theirs too"))?;
        assert_eq!(title.value(), "mine", "whatever the data says by now");

        title.set_value("mine again");
        title.dispatch_event(&plain("change"))?;
        assert!(!title.has_attribute("data-unsaved"), "on its way");
        page.apply(set("Mine again"))?;
        page.settle(true).await?;
        assert_eq!(title.value(), "Mine again", "as the data has it");
        assert!(!title.has_attribute("data-unsaved"));
        page.apply(set("later"))?;
        assert_eq!(title.value(), if focus { "Mine again" } else { "later" });

        ticked.set_checked(true);
        ticked.dispatch_event(&plain("change"))?;
        page.settle(false).await?;
        assert!(!ticked.checked() && !ticked.has_attribute("data-unsaved"));
    }
    Ok(())
}

/// A form that is refused keeps the text of each field it sent, whatever is
/// drawn meanwhile, and what was chosen in it. Sent again, nothing is marked.
#[wasm_bindgen_test]
async fn it_keeps_the_text_of_a_form_that_was_refused() -> Result<(), JsValue> {
    let page = Answered::new()?;
    let mut form = bound("form", serde_json::json!([]), 0, "Value");
    form["Element"]["events"][0]["kind"] = "submit".into();
    form["Element"]["events"][0]["reads"] =
        serde_json::json!([{ "Control": "title" }, { "Control": "urgent" }]);
    let field = |value: &str| {
        element(
            "input",
            serde_json::json!([["name", "title"], ["value", value]]),
        )
    };
    let tick = element(
        "input",
        serde_json::json!([["name", "urgent"], ["type", "checkbox"]]),
    );
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": form } },
        { "Create": { "id": 1, "node": field("old") } },
        { "Create": { "id": 2, "node": tick } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
        { "Place": { "id": 2, "parent": 0, "before": null } },
        { "Place": { "id": 0, "parent": null, "before": null } },
    ]))?;
    let (form, title) = (page.at("form")?, page.at("[name=title]")?);
    let title: HtmlInputElement = title.dyn_into()?;
    let urgent: HtmlInputElement = page.at("[name=urgent]")?.dyn_into()?;
    let theirs = serde_json::json!([{ "Set": { "id": 1, "node": field("theirs") } }]);
    title.set_value("mine");
    urgent.set_checked(true);
    let submit = plain("submit");
    form.dispatch_event(&submit)?;
    assert_eq!(
        *page.event.borrow(),
        JsValue::from(submit),
        "the event itself"
    );
    page.apply(theirs)?;
    assert_eq!(title.value(), "mine", "not judged yet");
    page.settle(false).await?;
    assert_eq!(title.value(), "mine");
    assert!(title.has_attribute("data-unsaved") && urgent.checked());

    form.dispatch_event(&plain("submit"))?;
    assert!(!title.has_attribute("data-unsaved"));
    page.settle(true).await?;
    assert!(!title.has_attribute("data-unsaved") && urgent.checked());
    Ok(())
}

/// Text that no event sent is not judged by one: someone types on in a field
/// while the key event of what is around it waits, and a drawing in between.
#[wasm_bindgen_test]
async fn it_leaves_text_that_an_event_does_not_send() -> Result<(), JsValue> {
    for done in [true, false] {
        let page = Answered::new()?;
        let mut around = bound("div", serde_json::json!([]), 0, "Value");
        around["Element"]["events"][0]["kind"] = "keydown".into();
        around["Element"]["events"][0]["reads"] = serde_json::json!(["Time"]);
        let field = |title: &str| {
            let given = serde_json::json!([["title", title], ["value", "old"]]);
            element("input", given)
        };
        page.apply(serde_json::json!([
            { "Begin": { "version": 5 } },
            { "Create": { "id": 0, "node": around } },
            { "Create": { "id": 1, "node": field("one") } },
            { "Place": { "id": 1, "parent": 0, "before": null } },
            { "Place": { "id": 0, "parent": null, "before": null } },
        ]))?;
        let input: HtmlInputElement = page.at("input")?.dyn_into()?;
        input.focus()?;
        input.set_value("half a sent");
        input.dispatch_event(&plain("keydown"))?;
        page.apply(serde_json::json!([{ "Set": { "id": 1, "node": field("two") } }]))?;
        page.settle(done).await?;
        assert_eq!(input.value(), "half a sent", "done: {done}");
        assert_eq!(input.title(), "two");
    }
    Ok(())
}

/// A form, one row, whose one field is read.
fn form_of(field: &serde_json::Value) -> serde_json::Value {
    let mut form = bound("form", serde_json::json!([]), 0, "Value");
    form["Element"]["events"][0]["kind"] = "submit".into();
    form["Element"]["events"][0]["reads"] = serde_json::json!([{ "Control": "title" }]);
    serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": form, "row": "a" } },
        { "Create": { "id": 1, "node": field } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
        { "Place": { "id": 0, "parent": null, "before": null } },
    ])
}

fn title_field(value: &str) -> serde_json::Value {
    let given = serde_json::json!([["name", "title"], ["value", value]]);
    element("input", given)
}

/// A field of a refused form that nobody typed in follows the data, so that
/// the form sent again writes nothing old over someone else's change. One that
/// was typed back to what the data says is no longer marked, either.
#[wasm_bindgen_test]
async fn it_keeps_no_text_that_nobody_typed() -> Result<(), JsValue> {
    let page = Answered::new()?;
    page.apply(form_of(&title_field("old")))?;
    let set = |value: &str| serde_json::json!([{ "Set": { "id": 1, "node": title_field(value) } }]);
    let (form, title) = (page.at("form")?, page.at("input")?);
    let title: HtmlInputElement = title.dyn_into()?;
    form.dispatch_event(&plain("submit"))?;
    page.apply(set("theirs"))?;
    page.settle(false).await?;
    assert_eq!(title.value(), "theirs");
    assert!(!title.has_attribute("data-unsaved"));

    title.set_value("mine");
    form.dispatch_event(&plain("submit"))?;
    page.settle(false).await?;
    assert!(title.has_attribute("data-unsaved"));
    title.set_value("theirs");
    form.dispatch_event(&plain("submit"))?;
    page.settle(true).await?;
    assert!(!title.has_attribute("data-unsaved"));
    page.apply(set("later"))?;
    assert_eq!(title.value(), "later");
    Ok(())
}

/// A form is sent, the host starts over with what it stored in its answer:
/// the field shows that, not what was typed.
#[wasm_bindgen_test]
async fn it_shows_what_was_stored_of_a_form_over_a_restart() -> Result<(), JsValue> {
    let page = Answered::new()?;
    page.apply(form_of(&title_field("")))?;
    let title: HtmlInputElement = page.at("input")?.dyn_into()?;
    title.focus()?;
    title.set_value("milk");
    page.at("form")?.dispatch_event(&plain("submit"))?;
    page.apply(form_of(&title_field("Milk")))?;
    page.settle(true).await?;
    let title: HtmlInputElement = page.at("input")?.dyn_into()?;
    assert_eq!(title.value(), "Milk");
    assert!(!title.has_attribute("data-unsaved"));
    Ok(())
}

/// Someone fills in a form after a pause: a title is typed, and the next one
/// begun while the first is on its way. The host was stopped, so the answer is a
/// whole new stream with the first title in it. The second keeps its text,
/// selection and focus, and is saved in its turn.
#[wasm_bindgen_test]
async fn it_keeps_the_next_field_while_the_first_is_saved() -> Result<(), JsValue> {
    let (_, root) = mount_root()?;
    let replies = serde_json::json!([
        told(200, "7", &[title_of(""), title_of("")]),
        told(200, "8", &[title_of("first"), title_of("")]),
        { "status": 200, "json": { "nonce": "8", "from": 5, "ops": [
            { "Set": { "id": 1, "node": title_of("second") } }
        ] } },
    ]);
    let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
    let say = js_sys::Function::new_no_args("");
    let page = connect_page(&root, &host.transport(), &say);
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    let inputs = root.query_selector_all("input")?;
    let first: HtmlInputElement = inputs.get(0).ok_or("a first")?.dyn_into()?;
    let second: HtmlInputElement = inputs.get(1).ok_or("a second")?.dyn_into()?;
    first.set_value("first");
    first.dispatch_event(&plain("change"))?;
    second.focus()?;
    second.set_value("sec");
    second.set_selection_range(1, 2)?;
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    wasm_bindgen_futures::JsFuture::from(pause(0)).await?;
    assert_eq!(
        (first.value(), second.value()),
        ("first".into(), "sec".into())
    );
    assert!(first.is_connected() && focused_on(&second)?);
    assert_eq!(
        (second.selection_start()?, second.selection_end()?),
        (Some(1), Some(2))
    );

    second.set_value("second");
    second.dispatch_event(&plain("change"))?;
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    assert_eq!(
        (first.value(), second.value()),
        ("first".into(), "second".into())
    );
    let posted: Vec<serde_json::Value> = serde_json::from_str(&host.posted()).map_err(failed)?;
    assert_eq!(posted.len(), 3, "each once");
    assert_eq!(posted[2][1]["nonce"], "8");
    root.remove();
    Ok(())
}

/// A page that goes sends at once what waited for an earlier answer, each event
/// once, and says that it is going. One that comes back takes the answers.
#[wasm_bindgen_test]
async fn it_sends_what_waits_as_the_page_goes() -> Result<(), JsValue> {
    let (_, root) = mount_root()?;
    let controls = [title_of("a"), title_of("b"), title_of("c")];
    let mut slow =
        serde_json::json!({ "status": 200, "json": { "nonce": "7", "from": 7, "ops": [] } });
    slow["wait"] = 50.into();
    let replies = serde_json::json!([told(200, "7", &controls), slow, slow, slow]);
    let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
    let say = js_sys::Function::new_no_args("");
    let page = connect_page(&root, &host.transport(), &say);
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    let inputs = root.query_selector_all("input")?;
    for at in 0..3 {
        let input: HtmlInputElement = inputs.get(at).ok_or("an input")?.dyn_into()?;
        input.set_value(&format!("new {at}"));
        input.dispatch_event(&plain("change"))?;
    }
    let posted = || -> Result<Vec<serde_json::Value>, JsValue> {
        serde_json::from_str(&host.posted()).map_err(failed)
    };
    wasm_bindgen_futures::JsFuture::from(pause(10)).await?;
    assert_eq!(posted()?.len(), 2, "one at a time");
    let window = web_sys::window().ok_or("a window")?;
    window.dispatch_event(&plain("pagehide"))?;
    let sent = posted()?;
    let going: Vec<_> = sent[1..]
        .iter()
        .map(|each| each[1]["leaving"] == true)
        .collect();
    assert_eq!(going, [false, true, true], "at once");
    let texts: Vec<_> = sent[1..]
        .iter()
        .map(|each| each[1]["fired"]["data"][0]["Text"].clone())
        .collect();
    assert_eq!(texts, ["new 0", "new 1", "new 2"]);
    assert_eq!(sent[2][1]["fired"]["command"], "a command");
    window.dispatch_event(&plain("pagehide"))?;
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    assert_eq!(posted()?.len(), 4, "each once");
    root.remove();
    Ok(())
}

/// A stream that breaks off at any of its first ops leaves an empty page, on
/// which nothing of either stream is heard, and the next one draws each node
/// once.
#[wasm_bindgen_test]
fn it_draws_the_page_after_a_stream_that_broke_off() -> Result<(), JsValue> {
    let list = |first: u32| {
        let mut ops = vec![serde_json::json!({ "Begin": { "version": 5 } })];
        for at in 0..2 {
            let node = bound("input", serde_json::json!([]), first + at, "Value");
            let id = first + at;
            ops.push(
                serde_json::json!({ "Create": { "id": id, "node": node, "row": at.to_string() } }),
            );
            ops.push(serde_json::json!({ "Place": { "id": id, "parent": null, "before": null } }));
        }
        ops
    };
    for cut in 1..=5 {
        let page = Applied::new()?;
        page.apply(list(0).into())?;
        let old = page.at("input")?;
        let mut broken = list(10);
        broken.insert(
            cut,
            serde_json::json!({ "Set": { "id": 999, "node": { "Text": "" } } }),
        );
        assert!(page.apply(broken.into()).is_err());
        assert_eq!(page.html(), "", "cut at {cut}");
        old.dispatch_event(&plain("change"))?;
        assert_eq!(
            page.take_fired(),
            Vec::<serde_json::Value>::new(),
            "cut at {cut}"
        );
        page.apply(list(20).into())?;
        assert_eq!(page.root.query_selector_all("input")?.length(), 2);
        page.at("input")?.dispatch_event(&plain("change"))?;
        let fired = page.take_fired();
        assert_eq!(fired.len(), 1, "cut at {cut}: {fired:?}");
        assert_eq!(fired[0]["binding"], 20);
    }
    Ok(())
}

/// Two titles are typed as the worker stops, and the next one draws the page
/// the same. The first is saved by what it posts, and the page isn't told of a
/// change; the second waits, and stays on the page until it was sent too. A
/// title that comes to nothing is then as the data has it, and what was refused
/// stands said.
#[cfg(feature = "wire")]
#[wasm_bindgen_test]
async fn it_sends_what_waited_to_the_next_stream_by_what_it_posts() -> Result<(), JsValue> {
    let (_, root) = mount_root()?;
    let names = ["card:1", "card:2", "card:3"];
    let cards = std::rc::Rc::new(std::cell::RefCell::new(Cards::drawn(7, &names)?));
    let (host, page_root) = (cards.clone(), root.clone());
    let shown = std::rc::Rc::new(std::cell::RefCell::new(Vec::<String>::new()));
    let seen = shown.clone();
    let answer = move |path: String, body: JsValue| -> Result<JsValue, JsValue> {
        let body = String::from(js_sys::JSON::stringify(&body)?);
        let body = serde_json::from_str(&body).map_err(failed)?;
        let mut host = host.borrow_mut();
        let third = page_root.query_selector_all("input")?.get(2);
        if let Some(third) = third.filter(|_| path != "/ops") {
            let third: HtmlInputElement = third.dyn_into()?;
            seen.borrow_mut().push(third.value());
        }
        if path != "/ops" && host.nonce == 7 {
            // The same cards, under a new stream.
            *host = Cards::drawn(8, &names)?;
            host.knows = true;
        }
        let reply = match path.as_str() {
            "/ops" => serde_json::json!({ "status": 200, "json": host.since() }),
            _ => {
                let mut reply = host.fired(&body)?;
                if reply["status"] == 204 {
                    reply = serde_json::json!({ "status": 200, "json": host.since() });
                }
                reply
            }
        };
        js_sys::JSON::parse(&reply.to_string())
    };
    let transport = wasm_bindgen::closure::Closure::<
        dyn FnMut(String, JsValue) -> Result<JsValue, JsValue>,
    >::new(answer);
    let said = std::rc::Rc::new(std::cell::RefCell::new(String::new()));
    let heard = said.clone();
    let say = wasm_bindgen::closure::Closure::<dyn FnMut(JsValue)>::new(move |text: JsValue| {
        *heard.borrow_mut() = text.as_string().unwrap_or_default();
    });
    let page = connect_page(
        &root,
        transport.as_ref().unchecked_ref(),
        say.as_ref().unchecked_ref(),
    );
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    let inputs = root.query_selector_all("input")?;
    let input = |at: u32| -> Result<HtmlInputElement, JsValue> {
        inputs
            .get(at)
            .ok_or("an input")?
            .dyn_into()
            .map_err(Into::into)
    };
    for (at, title) in [(0, "one"), (1, "two"), (2, "three")] {
        input(at)?.set_value(title);
        input(at)?.dispatch_event(&plain("change"))?;
    }
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    wasm_bindgen_futures::JsFuture::from(pause(0)).await?;
    assert_eq!(
        cards.borrow().invoked,
        [
            "(:card/rename! {:card card:1 :title \"one\"})",
            "(:card/rename! {:card card:2 :title \"two\"})",
            "(:card/rename! {:card card:3 :title \"three\"})",
        ],
        "each once, to its own card"
    );
    assert_eq!(cards.borrow().refused, 0);
    assert_eq!(*shown.borrow(), ["three"; 3], "kept while it waits");
    // This host saves nothing, and says so by drawing the same.
    for at in 0..3 {
        assert!(input(at)?.is_connected());
        assert_eq!(input(at)?.value(), "", "as the data has it");
    }

    // The worker stops again, and the first card is gone.
    let mut next = Cards::drawn(9, &["card:2"])?;
    next.knows = true;
    *cards.borrow_mut() = next;
    for (at, title) in [(0, "lost"), (1, "kept")] {
        input(at)?.set_value(title);
        input(at)?.dispatch_event(&plain("change"))?;
    }
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    assert_eq!(
        cards.borrow().invoked,
        ["(:card/rename! {:card card:2 :title \"kept\"})"]
    );
    assert_eq!(cards.borrow().refused, 1);
    assert_eq!(*said.borrow(), "the page is of another stream");
    root.remove();
    Ok(())
}

/// Someone types on while an event waits behind the one before it. The
/// answer to the first is not the answer to the second: it leaves what was
/// typed, and so does the second's, which marks it as refused.
#[wasm_bindgen_test]
async fn it_takes_an_answer_for_the_first_of_two_waiting_events() -> Result<(), JsValue> {
    let (_, root) = mount_root()?;
    let set = |value: &str| serde_json::json!([{ "Set": { "id": 0, "node": title_of(value) } }]);
    let replies = serde_json::json!([
        { "status": 200, "json": { "nonce": "7", "from": 0, "ops": two_controls() } },
        { "status": 200, "json": { "nonce": "7", "from": 5, "ops": set("a") } },
        { "status": 409, "json": { "refused": "it changed", "since":
            { "nonce": "7", "from": 6, "ops": set("a") } } },
    ]);
    let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
    let held = std::rc::Rc::new(std::cell::RefCell::new(Vec::new()));
    let (heard, title) = (held.clone(), root.clone());
    let hold = std::rc::Rc::new(move || {
        if let Ok(Some(input)) = title.query_selector("input:not([type])") {
            let input: HtmlInputElement = input.unchecked_into();
            heard.borrow_mut().push(input.value());
        }
    });
    // What the input holds as each request starts, so once the first's answer
    // was applied, and as the refusal is said.
    let (transport, holds) = (host.transport(), hold.clone());
    let transport = wasm_bindgen::closure::Closure::<
        dyn FnMut(JsValue, JsValue) -> Result<JsValue, JsValue>,
    >::new(move |path: JsValue, body: JsValue| {
        holds();
        transport.call2(&JsValue::NULL, &path, &body)
    });
    let say = wasm_bindgen::closure::Closure::<dyn FnMut(JsValue)>::new(move |text: JsValue| {
        if text.as_string().is_some_and(|text| !text.is_empty()) {
            hold();
        }
    });
    let page = connect_page(
        &root,
        transport.as_ref().unchecked_ref(),
        say.as_ref().unchecked_ref(),
    );
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    let input: HtmlInputElement = root
        .query_selector("input:not([type])")?
        .ok_or("the title")?
        .dyn_into()?;
    input.focus()?;
    for typed in ["a", "ab"] {
        input.set_value(typed);
        input.dispatch_event(&plain("change"))?;
    }
    wasm_bindgen_futures::JsFuture::from(page.settled()).await?;
    assert_eq!(*held.borrow(), ["ab", "ab", "ab"], "what was typed stays");
    wasm_bindgen_futures::JsFuture::from(pause(0)).await?;
    assert_eq!(input.value(), "ab", "the second was refused");
    assert!(input.has_attribute("data-unsaved"));
    root.remove();
    Ok(())
}

/// A person types into a text input, selects part of it and commits it
/// (`change`) while still in it, and the host's answer sets the input to
/// what they typed, as a rename does (milestone 1's demo, step 5): the
/// input is the same element, keeps its focus, and keeps its selection.
#[wasm_bindgen_test]
fn it_keeps_an_inputs_focus_and_selection_through_the_answer_to_its_change() -> Result<(), JsValue>
{
    let page = Applied::new()?;
    page.apply(two_controls())?;
    let input: HtmlInputElement = page.at("input:not([type])")?.dyn_into()?;
    input.focus()?;
    input.set_value("Oat milk");
    input.set_selection_range(1, 4)?;
    input.dispatch_event(&plain("change"))?;
    page.apply(serde_json::json!([{ "Set": { "id": 0, "node": title_of("Oat milk") } }]))?;
    let after = page.at("input:not([type])")?;
    assert!(after.is_same_node(Some(&input)), "the same element");
    assert!(focused_on(&input)?, "its focus");
    assert_eq!(input.value(), "Oat milk");
    assert_eq!(
        (input.selection_start()?, input.selection_end()?),
        (Some(1), Some(4)),
        "its selection"
    );
    Ok(())
}

/// An event whose answer set nothing leaves nothing behind: once the
/// answer was applied, a later Set of the input, someone typing in it,
/// leaves what they typed, as it would had the event never fired.
#[wasm_bindgen_test]
async fn it_forgets_an_event_once_its_answer_was_applied() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(two_controls())?;
    let input: HtmlInputElement = page.at("input:not([type])")?.dyn_into()?;
    input.focus()?;
    input.set_value("mine");
    input.dispatch_event(&plain("change"))?;
    // The page's `fire` here answers at once: the answer set nothing.
    wasm_bindgen_futures::JsFuture::from(js_sys::Promise::resolve(&JsValue::NULL)).await?;
    page.apply(serde_json::json!([
        { "Set": { "id": 0, "node": element("input", serde_json::json!([["value", "theirs"]])) } }
    ]))?;
    assert_eq!(
        input.value(),
        "mine",
        "a focused input keeps what was typed"
    );
    Ok(())
}

/// A select is set to the value a Set gives it, as an input is: what a
/// host puts back of a choice the data did not take.
#[wasm_bindgen_test]
fn it_sets_a_selects_value() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": element("select", serde_json::json!([])) } },
        { "Create": { "id": 1, "node": element("option", serde_json::json!([["value", "a"]])) } },
        { "Create": { "id": 2, "node": element("option", serde_json::json!([["value", "b"]])) } },
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
        { "Place": { "id": 2, "parent": 0, "before": null } },
    ]))?;
    let select: web_sys::HtmlSelectElement = page.at("select")?.dyn_into()?;
    assert_eq!(select.value(), "a");
    page.apply(serde_json::json!([
        { "Set": { "id": 0, "node": element("select", serde_json::json!([["value", "b"]])) } }
    ]))?;
    assert_eq!(select.value(), "b");
    Ok(())
}

/// A select made with a value shows that value once its options are
/// placed under it, not the first option: the value is set before the
/// options are there to take it.
#[wasm_bindgen_test]
fn it_shows_the_value_a_select_is_made_with() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": element("select", serde_json::json!([["value", "b"]])) } },
        { "Create": { "id": 1, "node": element("option", serde_json::json!([["value", "a"]])) } },
        { "Create": { "id": 2, "node": element("option", serde_json::json!([["value", "b"]])) } },
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
        { "Place": { "id": 2, "parent": 0, "before": null } },
    ]))?;
    let select: web_sys::HtmlSelectElement = page.at("select")?.dyn_into()?;
    assert_eq!(select.value(), "b");
    Ok(())
}

/// Ops a page cannot apply part way, a `Set` of a node it does not hold,
/// leave the page no longer where it says it stands: the next poll asks
/// for the stream from its start, nonce `"0"` and after `0`, so the
/// page is drawn again from a `Begin` and shows each node once, not a
/// second copy of what was applied before the op that threw.
#[wasm_bindgen_test]
async fn it_asks_for_the_stream_again_after_ops_it_cannot_apply() -> Result<(), JsValue> {
    let (_, root) = mount_root()?;
    let span = serde_json::json!({ "Element": {
        "tag": "span", "attributes": [], "events": []
    } });
    let replies = serde_json::json!([
        { "status": 200, "json": { "nonce": "7", "from": 0, "ops": [
            { "Begin": { "version": 5 } },
            { "Create": { "id": 1, "node": span } },
            { "Place": { "id": 1, "parent": null, "before": null } },
            { "Set": { "id": 9, "node": element("span", serde_json::json!([])) } },
        ] } },
        { "status": 200, "json": { "nonce": "8", "from": 0, "ops": [
            { "Begin": { "version": 5 } },
            { "Create": { "id": 1, "node": span } },
            { "Place": { "id": 1, "parent": null, "before": null } },
        ] } },
    ]);
    let host = scripted(&js_sys::JSON::parse(&replies.to_string())?);
    let said = Posted::default();
    let heard = said.clone();
    let say = wasm_bindgen::closure::Closure::<dyn FnMut(JsValue)>::new(move |text: JsValue| {
        if let Some(text) = text.as_string().filter(|text| !text.is_empty()) {
            heard.borrow_mut().push(serde_json::Value::String(text));
        }
    });
    let page = connect_page(&root, &host.transport(), say.as_ref().unchecked_ref());
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    assert!(!said.borrow().is_empty(), "the op that threw is said");
    wasm_bindgen_futures::JsFuture::from(page.poll()).await?;
    let posted: serde_json::Value = serde_json::from_str(&host.posted()).map_err(failed)?;
    let posted = posted.as_array().ok_or("posted")?;
    assert_eq!(posted.len(), 2, "{posted:?}");
    assert_eq!(posted[1][1]["nonce"], "0", "from the stream's start");
    assert_eq!(posted[1][1]["after"], 0, "from the stream's start");
    assert_eq!(
        root.query_selector_all("span")?.length(),
        1,
        "each node once"
    );
    root.remove();
    Ok(())
}

/// The JSON a page posts of what it was handed.
type Posted = std::rc::Rc<std::cell::RefCell<Vec<serde_json::Value>>>;

/// A mount root under the page's body, the applier mounted on it, and
/// each `Fired` it sent, as the JSON a page posts.
struct Applied {
    root: Element,
    applier: Applier,
    fired: Posted,
    _fire: wasm_bindgen::closure::Closure<dyn FnMut(JsValue)>,
}

impl Applied {
    fn new() -> Result<Self, JsValue> {
        Applied::on(|root| root.clone().into())
    }

    /// An applier mounted on what `given` makes of the root.
    fn on(given: impl Fn(&Element) -> JsValue) -> Result<Self, JsValue> {
        let (_, root) = mount_root()?;
        let fired = Posted::default();
        let sent = fired.clone();
        let fire = wasm_bindgen::closure::Closure::<dyn FnMut(JsValue)>::new(move |each| {
            let text = js_sys::JSON::stringify(&each)
                .ok()
                .and_then(|text| text.as_string())
                .unwrap_or_default();
            sent.borrow_mut()
                .push(serde_json::from_str(&text).unwrap_or(serde_json::Value::Null));
        });
        let applier = mount_applier(given(&root).unchecked_ref(), fire.as_ref().unchecked_ref());
        Ok(Applied {
            root,
            applier,
            fired,
            _fire: fire,
        })
    }

    /// `ops`, as serde writes them, applied.
    fn apply(&self, ops: serde_json::Value) -> Result<(), JsValue> {
        self.applier.apply(&js_sys::JSON::parse(&ops.to_string())?)
    }

    /// The mount root's markup.
    fn html(&self) -> String {
        self.root.inner_html()
    }

    /// The element at `selector` under the root.
    fn at(&self, selector: &str) -> Result<Element, JsValue> {
        self.root
            .query_selector(selector)?
            .ok_or_else(|| failed(format!("no {selector} in {}", self.html())))
    }

    /// What the applier sent, taken.
    fn take_fired(&self) -> Vec<serde_json::Value> {
        std::mem::take(&mut *self.fired.borrow_mut())
    }
}

type Fire = wasm_bindgen::closure::Closure<dyn FnMut(JsValue, bool, JsValue) -> js_sys::Promise>;

/// An applier whose events a test answers.
struct Answered {
    page: Applied,
    settle: std::rc::Rc<std::cell::RefCell<Option<js_sys::Function>>>,
    /// The event the last was read off.
    event: std::rc::Rc<std::cell::RefCell<JsValue>>,
    _fire: Fire,
}

impl std::ops::Deref for Answered {
    type Target = Applied;

    fn deref(&self) -> &Applied {
        &self.page
    }
}

impl Answered {
    fn new() -> Result<Self, JsValue> {
        let mut page = Applied::new()?;
        let settle = std::rc::Rc::<std::cell::RefCell<_>>::default();
        let event = std::rc::Rc::new(std::cell::RefCell::new(JsValue::NULL));
        let (keep, seen) = (settle.clone(), event.clone());
        let fire = Fire::new(move |_, _, event| {
            *seen.borrow_mut() = event;
            js_sys::Promise::new(&mut |done, _| *keep.borrow_mut() = Some(done))
        });
        page.applier = mount_applier(&page.root, fire.as_ref().unchecked_ref());
        Ok(Answered {
            page,
            settle,
            event,
            _fire: fire,
        })
    }

    /// The last event's answer was applied: it was `done`, or refused.
    async fn settle(&self, done: bool) -> Result<(), JsValue> {
        let settle = self.settle.borrow_mut().take().ok_or("no event")?;
        settle.call1(&JsValue::NULL, &done.into())?;
        wasm_bindgen_futures::JsFuture::from(pause(0)).await?;
        Ok(())
    }
}

impl Drop for Applied {
    fn drop(&mut self) {
        self.root.remove();
    }
}

/// An element op's node: `tag`, its attributes and no events.
fn element(tag: &str, attributes: serde_json::Value) -> serde_json::Value {
    serde_json::json!({ "Element": { "tag": tag, "attributes": attributes, "events": [] } })
}

/// What a page's script sets on an element stays until the host gives that
/// attribute another value: a `Set` writes only what differs from what the
/// host said last, in the `Create` or in the `Set` before, a value taken away
/// too.
#[cfg(feature = "wire")]
#[wasm_bindgen_test]
fn it_leaves_what_a_script_set_until_the_host_says_another_value() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let row = |class: &str, title: Option<&str>, hidden: Option<&str>| {
        element(
            "div",
            serde_json::json!([["class", class], ["title", title], ["hidden", hidden]]),
        )
    };
    let set = |node| page.apply(serde_json::json!([{ "Set": { "id": 0, "node": node } }]));
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": row("row", Some("one"), None) } },
        { "Place": { "id": 0, "parent": null, "before": null } },
    ]))?;
    let div = page.at("div")?;
    div.set_attribute("class", "row open")?;
    div.set_attribute("hidden", "")?;

    set(row("row", Some("two"), None))?;
    assert_eq!(div.get_attribute("title").as_deref(), Some("two"));
    assert_eq!(div.get_attribute("class").as_deref(), Some("row open"));
    assert!(
        div.has_attribute("hidden"),
        "the host said nothing new of it"
    );

    set(row("row", None, None))?;
    assert!(!div.has_attribute("title"), "taken away by the host");
    assert_eq!(div.get_attribute("class").as_deref(), Some("row open"));

    set(row("row done", None, None))?;
    assert_eq!(div.get_attribute("class").as_deref(), Some("row done"));
    div.set_attribute("class", "row done open")?;
    set(row("row done", Some("three"), None))?;
    assert_eq!(
        div.get_attribute("class").as_deref(),
        Some("row done open"),
        "compared with the last `Set`, not with the `Create`"
    );
    set(row("row", Some("three"), None))?;
    assert_eq!(div.get_attribute("class").as_deref(), Some("row"));
    Ok(())
}

/// The same of a row kept where the stream starts over: only what differs from
/// the stream before is written, and a `Set` that follows is compared with what
/// the new stream drew.
#[cfg(feature = "wire")]
#[wasm_bindgen_test]
fn it_leaves_what_a_script_set_on_a_row_a_new_stream_draws() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let row = |class: &str, title: &str| {
        element(
            "div",
            serde_json::json!([["class", class], ["title", title]]),
        )
    };
    let drawn = |node: serde_json::Value| {
        serde_json::json!([
            { "Begin": { "version": 5 } },
            { "Create": { "id": 0, "node": node, "row": "a" } },
            { "Place": { "id": 0, "parent": null, "before": null } },
        ])
    };
    page.apply(drawn(row("row", "one")))?;
    let div = page.at("div")?;
    div.set_attribute("class", "row open")?;

    page.apply(drawn(row("row", "two")))?;
    assert!(page.at("div")?.is_same_node(Some(&div)));
    assert_eq!(div.get_attribute("title").as_deref(), Some("two"));
    assert_eq!(div.get_attribute("class").as_deref(), Some("row open"));

    page.apply(drawn(row("row done", "two")))?;
    assert_eq!(div.get_attribute("class").as_deref(), Some("row done"));
    div.set_attribute("class", "row done open")?;
    page.apply(serde_json::json!([
        { "Set": { "id": 0, "node": row("row done", "three") } }
    ]))?;
    assert_eq!(div.get_attribute("title").as_deref(), Some("three"));
    assert_eq!(div.get_attribute("class").as_deref(), Some("row done open"));
    Ok(())
}

/// What a control holds stays the host's to say with every `Set`: a value it
/// says again is what the field shows, though a script wrote over it.
#[cfg(feature = "wire")]
#[wasm_bindgen_test]
fn it_says_again_what_a_control_holds() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let field = |title: &str| {
        element(
            "input",
            serde_json::json!([["value", "milk"], ["title", title]]),
        )
    };
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": field("one") } },
        { "Place": { "id": 0, "parent": null, "before": null } },
    ]))?;
    let input: HtmlInputElement = page.at("input")?.dyn_into()?;
    input.set_attribute("value", "scripted")?;
    input.set_value("typed");
    page.apply(serde_json::json!([{ "Set": { "id": 0, "node": field("two") } }]))?;
    assert_eq!(input.value(), "milk");
    assert_eq!(input.get_attribute("value").as_deref(), Some("milk"));
    Ok(())
}

/// `Begin` names the version: a stream in another is refused whole,
/// nothing of it applied, and one in this version empties the root and
/// forgets every node it held.
#[wasm_bindgen_test]
fn it_refuses_a_stream_of_another_version_and_begins_with_an_empty_root() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": element("p", serde_json::json!([])) } },
        { "Create": { "id": 1, "node": { "Text": "kept" } } },
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
    ]))?;
    assert_eq!(page.html(), "<p>kept</p>");

    // Version 3, before a binding said whether it posts, is refused: an
    // applier of it would send back every event, `dragover` too. Version
    // 4, before an element said its namespace, is refused: an applier of
    // it would make an SVG element as an HTML one. A later version is
    // refused as well.
    for version in [3, 4, 6] {
        let refused = page.apply(serde_json::json!([
            { "Begin": { "version": version } },
            { "Create": { "id": 5, "node": { "Text": "new" } } },
            { "Place": { "id": 5, "parent": null, "before": null } },
        ]));
        assert!(refused.is_err(), "version {version} is refused");
        assert_eq!(
            page.html(),
            "<p>kept</p>",
            "nothing of version {version} applied"
        );
    }
    // A stream whose `Begin` comes later is refused before its first op.
    let refused = page.apply(serde_json::json!([
        { "Set": { "id": 1, "node": { "Text": "changed" } } },
        { "Begin": { "version": 3 } },
    ]));
    assert!(refused.is_err());
    assert_eq!(page.html(), "<p>kept</p>");

    page.apply(serde_json::json!([{ "Begin": { "version": 5 } }]))?;
    assert_eq!(page.html(), "", "Begin empties the root");
    let forgotten = page.apply(serde_json::json!([
        { "Set": { "id": 1, "node": { "Text": "again" } } },
    ]));
    assert!(forgotten.is_err(), "Begin forgot the nodes it held");
    Ok(())
}

/// The in-page host makes an SVG element in the SVG namespace, and
/// refuses a `Set` that would give a node another namespace than the one
/// it was made in.
#[wasm_bindgen_test]
fn it_hosts_an_svg_element_in_the_svg_namespace() -> Result<(), JsValue> {
    use dialog_html::{HtmlHost, HtmlNode, Namespace};
    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let root = document.create_element("div")?;
    document.body().ok_or("a body")?.append_child(&root)?;
    let mut host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let element = |tag: &str, namespace| HtmlNode::Element {
        tag: tag.into(),
        namespace,
        attributes: vec![("r".into(), Some("4".into()))],
        events: Vec::new(),
    };
    let svg = host
        .create(element("svg", Namespace::Svg))
        .map_err(failed)?;
    let circle = host
        .create(element("circle", Namespace::Svg))
        .map_err(failed)?;
    // A row is built under its own node, then placed under the root, as
    // the mount does: once a node is under the root, none is fresh.
    host.place(&circle, Some(&svg), None).map_err(failed)?;
    host.place(&svg, None, None).map_err(failed)?;
    let made = root.query_selector("circle")?.ok_or("a circle")?;
    assert_eq!(
        made.namespace_uri().as_deref(),
        Some("http://www.w3.org/2000/svg")
    );
    let refused = host.set(&circle, element("circle", Namespace::Html));
    assert!(
        matches!(&refused, Err(dialog_html::HtmlError::Host(said)) if said.contains("namespace")),
        "a Set gives no node another namespace: {refused:?}"
    );
    Ok(())
}

/// An element the stream says is SVG's is made in the SVG namespace, so
/// the page draws it; one it says nothing of is a page's own element.
#[wasm_bindgen_test]
fn it_makes_an_svg_element_in_the_svg_namespace() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let svg = |tag: &str, attributes: serde_json::Value| {
        serde_json::json!({ "Element": {
            "tag": tag, "namespace": "Svg", "attributes": attributes, "events": []
        } })
    };
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": element("div", serde_json::json!([])) } },
        { "Create": { "id": 1, "node": svg("svg", serde_json::json!([["viewBox", "0 0 10 10"]])) } },
        { "Create": { "id": 2, "node": svg("circle", serde_json::json!([["r", "4"]])) } },
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
        { "Place": { "id": 2, "parent": 1, "before": null } },
    ]))?;
    let svg_namespace = Some("http://www.w3.org/2000/svg".to_string());
    assert_eq!(page.at("svg")?.namespace_uri(), svg_namespace);
    assert_eq!(page.at("circle")?.namespace_uri(), svg_namespace);
    assert_eq!(page.at("circle")?.get_attribute("r").as_deref(), Some("4"));
    assert_eq!(
        page.at("div")?.namespace_uri().as_deref(),
        Some("http://www.w3.org/1999/xhtml")
    );
    // A Set that would give the circle HTML's namespace is refused whole:
    // a node keeps the namespace it was made in.
    let refused = page.apply(serde_json::json!([
        { "Set": { "id": 2, "node": element("circle", serde_json::json!([["r", "9"]])) } },
    ]));
    assert!(
        matches!(&refused, Err(error) if error
            .dyn_ref::<js_sys::Error>()
            .is_some_and(|error| String::from(error.message())
                == "node 2 is not in the namespace its Set says")),
        "a Set of another namespace is refused: {refused:?}"
    );
    assert_eq!(
        page.at("circle")?.get_attribute("r").as_deref(),
        Some("4"),
        "nothing of the refused Set applied"
    );
    Ok(())
}

/// `Create` makes a detached node: a text as text, never parsed as
/// markup, and an element with each attribute that has a value set, one
/// with none left out.
#[wasm_bindgen_test]
fn it_creates_a_detached_node_setting_attributes_as_given() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": element("a", serde_json::json!([
            ["href", "/x?y=<z>"], ["title", null], ["class", "link"]
        ])) } },
        { "Create": { "id": 1, "node": { "Text": "<b>not bold</b>" } } },
    ]))?;
    assert_eq!(page.html(), "", "a created node is detached");
    page.apply(serde_json::json!([
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
    ]))?;
    let link = page.at("a")?;
    assert_eq!(link.get_attribute("href").as_deref(), Some("/x?y=<z>"));
    assert_eq!(link.get_attribute("class").as_deref(), Some("link"));
    assert!(
        !link.has_attribute("title"),
        "an attribute with no value is left out"
    );
    assert_eq!(link.text_content().as_deref(), Some("<b>not bold</b>"));
    assert!(
        page.root.query_selector("b")?.is_none(),
        "text is never markup"
    );
    Ok(())
}

/// `Set` touches only the attributes it lists: one with a value is set,
/// one with none removed, and one the page set itself stays. A text's
/// `Set` gives it new text.
#[wasm_bindgen_test]
fn it_sets_only_the_attributes_it_lists() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": element("p", serde_json::json!([
            ["class", "a"], ["title", "old"]
        ])) } },
        { "Create": { "id": 1, "node": { "Text": "one" } } },
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
    ]))?;
    let p = page.at("p")?;
    p.set_attribute("data-page", "mine")?;
    page.apply(serde_json::json!([
        { "Set": { "id": 0, "node": element("p", serde_json::json!([
            ["class", "b"], ["title", null]
        ])) } },
        { "Set": { "id": 1, "node": { "Text": "two" } } },
    ]))?;
    assert_eq!(p.get_attribute("class").as_deref(), Some("b"));
    assert!(
        !p.has_attribute("title"),
        "an attribute with no value is removed"
    );
    assert_eq!(
        p.get_attribute("data-page").as_deref(),
        Some("mine"),
        "an attribute the page set survives"
    );
    assert_eq!(p.text_content().as_deref(), Some("two"));
    Ok(())
}

/// The value of an input someone is typing in is theirs: a `Set` while it
/// is focused sets its attribute but not what it shows; once it is not
/// focused, a `Set` sets what it shows too.
#[wasm_bindgen_test]
fn it_leaves_a_focused_inputs_value_to_whoever_is_typing() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let input_of = |value: &str| element("input", serde_json::json!([["value", value]]));
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": input_of("first") } },
        { "Place": { "id": 0, "parent": null, "before": null } },
    ]))?;
    let input: HtmlInputElement = page.at("input")?.dyn_into()?;
    assert_eq!(input.value(), "first");
    input.focus()?;
    input.set_value("typed");
    page.apply(serde_json::json!([{ "Set": { "id": 0, "node": input_of("second") } }]))?;
    assert_eq!(
        input.value(),
        "typed",
        "a focused input keeps what was typed"
    );
    assert_eq!(input.get_attribute("value").as_deref(), Some("second"));
    input.blur()?;
    page.apply(serde_json::json!([{ "Set": { "id": 0, "node": input_of("third") } }]))?;
    assert_eq!(
        input.value(),
        "third",
        "an input no one is in shows the view's value"
    );
    Ok(())
}

/// `Place` puts a node under its parent before a sibling, or last; a node
/// already placed is moved, the same node.
#[wasm_bindgen_test]
fn it_places_before_a_sibling_and_moves_the_same_node() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let item = |name: &str| element("li", serde_json::json!([["id", name]]));
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": element("ul", serde_json::json!([])) } },
        { "Create": { "id": 1, "node": item("a") } },
        { "Create": { "id": 2, "node": item("b") } },
        { "Create": { "id": 3, "node": item("c") } },
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
        { "Place": { "id": 2, "parent": 0, "before": null } },
        { "Place": { "id": 3, "parent": 0, "before": 1 } },
    ]))?;
    assert_eq!(
        page.html(),
        r#"<ul><li id="c"></li><li id="a"></li><li id="b"></li></ul>"#
    );
    let b = page.at("#b")?;
    b.set_attribute("data-page", "mine")?;
    page.apply(serde_json::json!([{ "Place": { "id": 2, "parent": 0, "before": 3 } }]))?;
    assert_eq!(
        page.html(),
        r#"<ul><li id="b" data-page="mine"></li><li id="c"></li><li id="a"></li></ul>"#
    );
    let moved = page.at("#b")?;
    assert!(moved.is_same_node(Some(&b)), "a move keeps the node");
    assert_eq!(moved.get_attribute("data-page").as_deref(), Some("mine"));
    Ok(())
}

/// A row that is moved, as a rename moves one in a list in the order of its
/// names, keeps what the person is doing in it: the focus, a selection and its
/// direction, how far a text area is scrolled, and the selection of an editable
/// element. So where the page moves it in place (`moveBefore`), and where it is
/// taken out and put back, as under what stands for a root and has no such
/// method. In place, a field half typed in says no `blur`.
#[wasm_bindgen_test]
fn it_keeps_what_someone_is_doing_in_a_row_it_moves() -> Result<(), JsValue> {
    let probe = JsValue::from(mount_root()?.1);
    let in_place = js_sys::Reflect::has(&probe, &"moveBefore".into())?;
    for (given, in_place) in [
        (
            (|root: &Element| root.clone().into()) as fn(&Element) -> JsValue,
            in_place,
        ),
        (stand_in, false),
    ] {
        let page = Applied::on(given)?;
        let held = [
            element("button", serde_json::json!([])),
            element("input", serde_json::json!([])),
            element("textarea", serde_json::json!([["style", "height: 3em"]])),
            element("div", serde_json::json!([["contenteditable", "true"]])),
        ];
        let mut ops = vec![serde_json::json!({ "Begin": { "version": 5 } })];
        for (row, id) in [("a", 0), ("b", 1)] {
            let node = element("li", serde_json::json!([["id", row]]));
            ops.push(serde_json::json!({ "Create": { "id": id, "node": node, "row": row } }));
            ops.push(serde_json::json!({ "Place": { "id": id, "parent": null, "before": null } }));
        }
        for (at, node) in held.iter().enumerate() {
            let id = at + 2;
            ops.push(serde_json::json!({ "Create": { "id": id, "node": node } }));
            ops.push(serde_json::json!({ "Place": { "id": id, "parent": 0, "before": null } }));
        }
        page.apply(ops.into())?;

        let row = page.at("#a")?;
        let blurred = std::rc::Rc::new(std::cell::Cell::new(0));
        let count = blurred.clone();
        let blur = wasm_bindgen::closure::Closure::<dyn FnMut()>::new(move || {
            count.set(count.get() + 1);
        });
        // The first is moved to the end, then back.
        let mut last = true;
        let mut moved = || -> Result<(), JsValue> {
            let before = (!last).then_some(1);
            page.apply(serde_json::json!([
                { "Place": { "id": 0, "parent": null, "before": before } }
            ]))?;
            let stands = match last {
                true => page.root.last_element_child(),
                false => page.root.first_element_child(),
            };
            assert!(row.is_same_node(stands.as_deref()), "{}", page.html());
            last = !last;
            Ok(())
        };

        let button: HtmlElement = page.at("button")?.dyn_into()?;
        button.focus()?;
        moved()?;
        assert!(focused_on(&button)?, "a button ({in_place})");

        let input: HtmlInputElement = page.at("input")?.dyn_into()?;
        input.set_value("half typed");
        input.focus()?;
        input.set_selection_range_with_direction(2, 6, "backward")?;
        input.add_event_listener_with_callback("blur", blur.as_ref().unchecked_ref())?;
        moved()?;
        assert!(focused_on(&input)?, "an input ({in_place})");
        assert_eq!(input.value(), "half typed");
        assert_eq!(
            (
                input.selection_start()?,
                input.selection_end()?,
                input.selection_direction()?
            ),
            (Some(2), Some(6), Some("backward".to_string())),
            "its selection ({in_place})"
        );
        if in_place {
            assert_eq!(blurred.get(), 0, "it is not left");
        }

        let area: HtmlTextAreaElement = page.at("textarea")?.dyn_into()?;
        area.set_value(&"a line\n".repeat(60));
        area.focus()?;
        area.set_selection_range(20, 40)?;
        area.set_scroll_top(120.0);
        let scrolled = area.scroll_top();
        assert!(scrolled > 0.0, "it scrolls");
        moved()?;
        assert!(focused_on(&area)?, "a text area ({in_place})");
        assert_eq!(area.scroll_top(), scrolled, "its scroll ({in_place})");
        assert_eq!(
            (area.selection_start()?, area.selection_end()?),
            (Some(20), Some(40))
        );

        let editable: HtmlElement = page.at("[contenteditable]")?.dyn_into()?;
        editable.set_text_content(Some("some words"));
        editable.focus()?;
        let text = editable.first_child().ok_or("its text")?;
        let document = editable.owner_document().ok_or("a document")?;
        let selection = document.get_selection()?.ok_or("a selection")?;
        selection.set_base_and_extent(&text, 7, &text, 2)?;
        moved()?;
        assert!(focused_on(&editable)?, "an editable element ({in_place})");
        assert!(text.is_same_node(selection.anchor_node().as_ref()));
        assert_eq!(
            (selection.anchor_offset(), selection.focus_offset()),
            (7, 2),
            "its selection ({in_place})"
        );
        page.root.remove();
    }
    Ok(())
}

/// A node placed where it stands is not taken out and put back, so an element
/// of the page in it isn't told that it went.
#[wasm_bindgen_test]
fn it_leaves_a_node_placed_where_it_stands() -> Result<(), JsValue> {
    let page = Applied::new()?;
    let item = element("li", serde_json::json!([]));
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": element("ul", serde_json::json!([])) } },
        { "Create": { "id": 1, "node": item } },
        { "Create": { "id": 2, "node": item } },
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
        { "Place": { "id": 2, "parent": 0, "before": null } },
    ]))?;
    let seen = watched(&page.at("ul")?);
    page.apply(serde_json::json!([
        { "Place": { "id": 1, "parent": 0, "before": 2 } },
        { "Place": { "id": 2, "parent": 0, "before": null } },
    ]))?;
    assert_eq!(seen.take_records().length(), 0, "nothing is moved");
    page.apply(serde_json::json!([{ "Place": { "id": 2, "parent": 0, "before": 1 } }]))?;
    assert!(seen.take_records().length() > 0, "a move is seen");
    Ok(())
}

/// `Remove` takes a node out with everything under it, and forgets each
/// id it drops: a later op naming one is refused.
#[wasm_bindgen_test]
fn it_removes_a_node_and_forgets_what_it_drops() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": element("ul", serde_json::json!([])) } },
        { "Create": { "id": 1, "node": element("li", serde_json::json!([])) } },
        { "Create": { "id": 2, "node": element("p", serde_json::json!([])) } },
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
        { "Place": { "id": 2, "parent": null, "before": null } },
    ]))?;
    assert_eq!(page.html(), "<ul><li></li></ul><p></p>");
    page.apply(serde_json::json!([{ "Remove": { "id": 0, "dropped": [0, 1] } }]))?;
    assert_eq!(page.html(), "<p></p>");
    for id in [0, 1] {
        let forgotten = page.apply(serde_json::json!([
            { "Place": { "id": id, "parent": null, "before": null } },
        ]));
        assert!(forgotten.is_err(), "{id} is forgotten");
    }
    assert_eq!(page.html(), "<p></p>");
    Ok(())
}

/// `stopPropagation` is called where the binding says, and only there:
/// a click on a button whose binding stops it fires that binding alone,
/// not the one of the form around it, and the default is left as it is;
/// once the button's binding no longer stops it, both fire, the
/// button's first.
#[wasm_bindgen_test]
fn it_stops_an_event_going_further_where_the_binding_says() -> Result<(), JsValue> {
    let bound = |binding: u32, stop: bool| {
        serde_json::json!({
            "kind": "click",
            "binding": binding,
            "reads": [],
            "posts": true,
            "prevent_default": false,
            "stop_propagation": stop
        })
    };
    let with = |tag: &str, events: serde_json::Value| serde_json::json!({ "Element": { "tag": tag, "attributes": [], "events": events } });
    let page = Applied::new()?;
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": with("div", serde_json::json!([bound(1, false)])) } },
        { "Create": { "id": 1, "node": with("button", serde_json::json!([bound(2, true)])) } },
        { "Place": { "id": 0, "parent": null, "before": null } },
        { "Place": { "id": 1, "parent": 0, "before": null } },
    ]))?;
    let click = plain("click");
    page.at("button")?.dispatch_event(&click)?;
    assert!(!click.default_prevented(), "the default is left as it is");
    let bindings = |fired: Vec<serde_json::Value>| -> Vec<u64> {
        fired
            .iter()
            .filter_map(|each| each["binding"].as_u64())
            .collect()
    };
    assert_eq!(
        bindings(page.take_fired()),
        [2],
        "the div's binding never fires"
    );
    page.apply(serde_json::json!([
        { "Set": { "id": 1, "node": with("button", serde_json::json!([bound(2, false)])) } },
    ]))?;
    page.at("button")?.dispatch_event(&plain("click"))?;
    assert_eq!(
        bindings(page.take_fired()),
        [2, 1],
        "both fire, the button's first"
    );
    Ok(())
}

/// A binding that posts nothing, `{:prevent-default true}` on
/// `dragover`, prevents the event's default and sends nothing back.
#[wasm_bindgen_test]
fn it_prevents_the_default_and_sends_nothing_for_a_binding_that_posts_nothing()
-> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": { "Element": {
            "tag": "li",
            "attributes": [],
            "events": [{
                "kind": "dragover",
                "binding": 4,
                "reads": [],
                "posts": false,
                "prevent_default": true,
                "stop_propagation": false
            }]
        } } } },
        { "Place": { "id": 0, "parent": null, "before": null } },
    ]))?;
    let event = plain("dragover");
    page.at("li")?.dispatch_event(&event)?;
    assert!(
        event.default_prevented(),
        "the binding prevents the default"
    );
    let fired = page.take_fired();
    assert!(fired.is_empty(), "nothing is sent back: {fired:?}");
    Ok(())
}

/// A bound event sends back `{binding, data}`, each read as a `Datum`: a
/// string, a number or a boolean as it is, nothing there as `Absent`.
/// `preventDefault` is called where the binding says.
#[wasm_bindgen_test]
fn it_sends_back_what_a_bound_event_reads_as_datums() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": { "Element": {
            "tag": "input",
            "attributes": [["value", "hi"]],
            "events": [{
                "kind": "input",
                "binding": 7,
                "reads": [{ "Target": "Value" }, { "Current": "Checked" }, "Key", "Time",
                          "Submitter", { "Detail": ["n"] }],
                "posts": true,
                "prevent_default": true,
                "stop_propagation": false
            }]
        } } } },
        { "Place": { "id": 0, "parent": null, "before": null } },
    ]))?;
    let input = page.at("input")?;
    let event = plain("input");
    input.dispatch_event(&event)?;
    assert!(
        event.default_prevented(),
        "the binding prevents the default"
    );
    let fired = page.take_fired();
    let [fired] = fired.as_slice() else {
        return Err(failed(format!("one fired: {fired:?}")));
    };
    assert_eq!(
        fired.as_object().map(|fields| fields.len()),
        Some(2),
        "{fired}"
    );
    assert_eq!(fired["binding"], 7);
    let data = fired["data"].as_array().ok_or("the data")?;
    assert_eq!(data.len(), 6, "{fired}");
    assert_eq!(data[0], serde_json::json!({ "Text": "hi" }));
    assert_eq!(data[1], serde_json::json!({ "Boolean": false }));
    assert_eq!(
        data[2],
        serde_json::json!("Absent"),
        "a plain event has no key"
    );
    assert!(
        data[3]["Number"].is_number(),
        "the time is a number: {}",
        data[3]
    );
    assert_eq!(data[4], serde_json::json!("Absent"));
    assert_eq!(data[5], serde_json::json!("Absent"));
    #[cfg(feature = "wire")]
    {
        let read: dialog_html::Fired = serde_json::from_value(fired.clone()).map_err(failed)?;
        assert_eq!(read.binding, 7);
        assert_eq!(read.data[0], dialog_html::Datum::Text("hi".into()));
    }
    Ok(())
}

/// A number read off an event that JSON cannot spell, `NaN` or
/// `Infinity`, is sent as `Unreadable`, as an object is, never as the
/// `null` JSON would write of it; a finite one as it is, and a step past
/// nothing as `Absent`.
#[wasm_bindgen_test]
fn it_sends_a_number_json_cannot_spell_as_unreadable() -> Result<(), JsValue> {
    let page = Applied::new()?;
    page.apply(serde_json::json!([
        { "Begin": { "version": 5 } },
        { "Create": { "id": 0, "node": { "Element": {
            "tag": "div",
            "attributes": [],
            "events": [{
                "kind": "pick",
                "binding": 3,
                "reads": [{ "Detail": ["nan"] }, { "Detail": ["infinite"] },
                          { "Detail": ["below"] }, { "Detail": ["object"] },
                          { "Detail": ["finite"] }, { "Detail": ["missing", "deeper"] }],
                "posts": true,
                "prevent_default": false,
                "stop_propagation": false
            }]
        } } } },
        { "Place": { "id": 0, "parent": null, "before": null } },
    ]))?;
    let detail = js_sys::Object::new();
    for (name, value) in [
        ("nan", JsValue::from_f64(f64::NAN)),
        ("infinite", JsValue::from_f64(f64::INFINITY)),
        ("below", JsValue::from_f64(f64::NEG_INFINITY)),
        ("object", js_sys::Object::new().into()),
        ("finite", JsValue::from_f64(1.5)),
    ] {
        js_sys::Reflect::set(&detail, &JsValue::from_str(name), &value)?;
    }
    page.at("div")?.dispatch_event(&custom("pick", &detail))?;
    let fired = page.take_fired();
    assert_eq!(
        fired,
        [serde_json::json!({
            "binding": 3,
            "data": ["Unreadable", "Unreadable", "Unreadable", "Unreadable",
                     { "Number": 1.5 }, "Absent"]
        })]
    );
    #[cfg(feature = "wire")]
    {
        let read: dialog_html::Fired = serde_json::from_value(fired[0].clone()).map_err(failed)?;
        assert_eq!(read.data[0], dialog_html::Datum::Unreadable);
    }
    Ok(())
}

/// A stream's nonce crosses to a page and back as the page's own JSON
/// reads and writes it, and comes back the nonce it was: it crosses as
/// text. As a number it would not: a nonce drawn from the clock in
/// nanoseconds is past 2^53, and the page holds it as the nearest
/// double, another nonce.
#[cfg(feature = "wire")]
#[wasm_bindgen_test]
fn it_takes_a_nonce_through_a_pages_json_and_back_as_it_was() -> Result<(), JsValue> {
    let failed = |error: serde_json::Error| JsValue::from_str(&error.to_string());
    for nonce in [
        1_800_000_000_000_000_123_u64,
        1_765_432_109_876_543_211,
        u64::MAX,
        7,
    ] {
        let sent = serde_json::json!({
            "nonce": dialog_html::wire::nonce::serialize(&nonce, serde_json::value::Serializer)
                .map_err(failed)?,
            "from": 0,
        });
        // What the page reads, and what it sends back of it.
        let read = js_sys::JSON::parse(&sent.to_string())?;
        let held = js_sys::Reflect::get(&read, &JsValue::from_str("nonce"))?;
        let back = js_sys::Object::new();
        js_sys::Reflect::set(&back, &JsValue::from_str("nonce"), &held)?;
        let back: String = js_sys::JSON::stringify(&back)?.into();
        let back: serde_json::Value = serde_json::from_str(&back).map_err(failed)?;
        let returned = dialog_html::wire::nonce::deserialize(&back["nonce"]).map_err(failed)?;
        assert_eq!(returned, nonce, "the nonce came back as it was sent");

        // The same nonce as a number is held as another.
        if nonce > dialog_html::wire::nonce::EXACT {
            let read = js_sys::JSON::parse(&nonce.to_string())?;
            let back: String = js_sys::JSON::stringify(&read)?.into();
            assert_ne!(back, nonce.to_string(), "a page holds {nonce} as another");
        }
    }
    Ok(())
}

/// A page draws tonk's logo and a fold's chevron: each path in SVG's
/// namespace with its `viewBox` as written, so it has a size on the page. An
/// edit beside them leaves each as the node it was, a click on the chevron
/// fires its event, and a row's paint that would load something is left out.
#[wasm_bindgen_test]
fn it_draws_a_logo_and_a_chevron_and_leaves_them() -> Result<(), JsValue> {
    const FOLD: &str = r#"
        (concept :fold/title :the xyz.fold/title :as text)
        (concept :fold/toggle :the xyz.fold/toggle :as {:fold entity})
        (concept :fold/item :the xyz.fold/item :as {:html any})
        (view/html (?f :fold/item ?item)
          (?f :fold/title ?title)
          (?item = [:div
            [:svg {:viewBox "0 0 202 54" :width 202 :height 54 :fill "currentColor" :role "img" :aria-label "Tonk"}
              [:path {:d "M0 0h50v50h-50z"}] [:path {:d "M60 0h50v50h-50z"}] [:path {:d "M120 0h50v50h-50z"}]]
            [:svg {:viewBox "0 0 16 16" :aria-hidden "true" :onclick (:fold/toggle! {:fold ?f})}
              [:path {:d "M4 6l4 4 4-4" :stroke ?title}]]
            [:h2 ?title]]))"#;
    let places = places_of(FOLD, "(select (?f :fold/item {:html ?item}))")?;
    let [chain] = places.chains() else {
        return Err(failed("one chain"));
    };
    let of = || -> Result<Value, JsValue> { Ok(Value::Entity("f:1".parse().map_err(failed)?)) };
    let titled = |title: &str| ("title".to_string(), Some(Value::String(title.into())));
    let (_, root) = mount_root()?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let mut page = HtmlMount::new(host, places.clone()).map_err(failed)?;
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    let first = vec![Broadcast::Snapshot(LevelSnapshot {
        chain: chain.id.clone(),
        generation: 0,
        lineage: None,
        rows: vec![LevelRow {
            key: RowKey::new([("f", Some(of()?))]),
            holes: [("f".to_string(), Some(of()?)), titled("teal")]
                .into_iter()
                .collect(),
            children: Vec::new(),
        }],
    })];
    page.apply(&mount.apply(first).map_err(failed)?)
        .map_err(failed)?;

    let all = || -> Result<Vec<Element>, JsValue> {
        let found = root.query_selector_all("svg, path")?;
        (0..found.length())
            .map(|at| {
                let node = found.item(at).ok_or("a node")?;
                node.dyn_into::<Element>().map_err(JsValue::from)
            })
            .collect()
    };
    let drawn = all()?;
    assert_eq!(drawn.len(), 6, "{}", root.inner_html());
    for element in &drawn {
        assert_eq!(
            element.namespace_uri().as_deref(),
            Some("http://www.w3.org/2000/svg")
        );
    }
    assert_eq!(
        drawn[0].get_attribute("viewBox").as_deref(),
        Some("0 0 202 54")
    );
    let size = drawn[1].get_bounding_client_rect();
    assert!(size.width() > 0.0 && size.height() > 0.0, "a path is drawn");
    assert_eq!(drawn[5].get_attribute("stroke").as_deref(), Some("teal"));

    let click = web_sys::Event::new("click")?;
    drawn[4].dispatch_event(&click)?;
    assert_eq!(page.host_mut().take_fired().len(), 1);

    let loads = "url(https://example.org/seen)";
    let change = vec![Broadcast::Batch(LevelBatch {
        chain: chain.id.clone(),
        from: 0,
        to: 1,
        from_lineage: None,
        lineage: None,
        changes: vec![LevelChange::Changed {
            parents: Vec::new(),
            key: RowKey::new([("f", Some(of()?))]),
            holes: [titled(loads)].into_iter().collect(),
        }],
    })];
    page.apply(&mount.apply(change).map_err(failed)?)
        .map_err(failed)?;
    let title = root.query_selector("h2")?.ok_or("the title")?;
    assert_eq!(title.text_content().as_deref(), Some(loads));
    for (before, after) in drawn.iter().zip(all()?) {
        assert!(before.is_same_node(Some(&after)), "a node was made again");
    }
    assert_eq!(drawn[5].get_attribute("stroke"), None);
    root.remove();
    Ok(())
}

/// A page lays a column out as wide as its fact says, by a property of the
/// author's own, and in the same node when the fact changes. A value that would
/// begin another property changes nothing but that its own is gone.
#[wasm_bindgen_test]
fn it_lays_out_a_column_by_a_style_from_facts() -> Result<(), JsValue> {
    const COLUMN: &str = r#"
        (concept :column/wide :the xyz.column/wide :as text)
        (concept :column/item :the xyz.column/item :as {:html any})
        (view/html (?c :column/item ?item)
          (?c :column/wide ?wide)
          (?item = [:section {:style {:display "block" :width "var(--col-w, 90px)" :--col-w ?wide}}
                     "Inbox"]))"#;
    let places = places_of(COLUMN, "(select (?c :column/item {:html ?item}))")?;
    let [chain] = places.chains() else {
        return Err(failed("one chain"));
    };
    let chain = chain.id.clone();
    let column = places.get(&chain, 0).ok_or("the column")?.clone();
    let (_, root) = mount_root()?;
    let host = BrowserHost::new(root.clone(), || {}).map_err(failed)?;
    let mut page = HtmlMount::new(host, places.clone()).map_err(failed)?;
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    let first = vec![Broadcast::Snapshot(LevelSnapshot {
        chain: chain.clone(),
        generation: 0,
        lineage: None,
        rows: vec![row(&column, "inbox", "240px", vec![])],
    })];
    page.apply(&mount.apply(first).map_err(failed)?)
        .map_err(failed)?;
    let section = root.query_selector("section")?.ok_or("the column")?;
    assert_eq!(section.get_bounding_client_rect().width(), 240.0);

    for (at, (wide, drawn)) in [("300px", 300.0), ("1px; position: fixed", 90.0)]
        .into_iter()
        .enumerate()
    {
        let at = at as u64;
        let change = vec![Broadcast::Batch(LevelBatch {
            chain: chain.clone(),
            from: at,
            to: at + 1,
            from_lineage: None,
            lineage: None,
            changes: vec![LevelChange::Changed {
                parents: Vec::new(),
                key: key("inbox"),
                holes: row(&column, "inbox", wide, vec![]).holes,
            }],
        })];
        page.apply(&mount.apply(change).map_err(failed)?)
            .map_err(failed)?;
        let now = root.query_selector("section")?.ok_or("the column")?;
        assert!(section.is_same_node(Some(&now)), "a node was made again");
        assert_eq!(section.get_bounding_client_rect().width(), drawn, "{wide}");
    }
    root.remove();
    Ok(())
}
