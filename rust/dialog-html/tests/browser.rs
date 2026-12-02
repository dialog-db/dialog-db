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
use dialog_notation::view::mount::{
    Broadcast, Holes, LevelBatch, LevelChange, LevelRow, LevelSnapshot, Mount, RowKey,
};
use dialog_notation::view::places::{Places, Repeat};
use dialog_notation::{Analyzer, Plan, Step, compile_with, parse};
use wasm_bindgen::{JsCast as _, JsValue};
use wasm_bindgen_test::wasm_bindgen_test;
use web_sys::{Element, HtmlElement, HtmlInputElement, HtmlTextAreaElement};

wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

/// Notebooks, each a section of its cards, a card an input of its
/// title.
const NOTEBOOKS: &str = r#"
    (concept (notebook ?n name: ?name)
      (xyz.notebook/name of: ?n is: ?name as: :text cardinality: :one))
    (concept (card ?c notebook: ?n title: ?title)
      (xyz.card/notebook of: ?c is: ?n as: :entity cardinality: :one)
      (xyz.card/title of: ?c is: ?title as: :text cardinality: :one))
    (query (card/item ?c notebook: ?n is: ?item)
      (card ?c notebook: ?n title: ?title)
      (view ?item [:li [:input {:name ?title}]]))
    (query (notebook/cards ?n is: ?view)
      (notebook ?n name: ?name)
      (card/item _ notebook: ?n is: (distinct ?items))
      (view ?view [:section [:h2 ?name] [:ul ?items]]))
    (select (notebook/cards ?n is: ?view))"#;

fn failed(error: impl std::fmt::Display) -> JsValue {
    JsValue::from_str(&error.to_string())
}

fn plan() -> Result<Plan, JsValue> {
    plan_of(NOTEBOOKS)
}

/// The plan of [`NOTEBOOKS`] with its card drawn as `card`, which may
/// say `?title`.
fn plan_with(card: &str) -> Result<Plan, JsValue> {
    plan_of(&NOTEBOOKS.replace("[:li [:input {:name ?title}]]", card))
}

fn plan_of(source: &str) -> Result<Plan, JsValue> {
    let analysis = Analyzer::new()
        .map_err(failed)?
        .with_policies(dialog_html::policies())
        .analyze(&parse(source).map_err(failed)?);
    for tree in &analysis.analyzed {
        if let [Step::View(plan)] = compile_with(tree, &dialog_html::policies())
            .map_err(failed)?
            .as_slice()
        {
            return Ok((**plan).clone());
        }
    }
    Err(failed(format!("no view: {:?}", analysis.diagnostics)))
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
    let places = Places::of(&plan()?).map_err(failed)?;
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

/// Notebooks whose card is an input holding its title as its value.
const VALUED: &str = r#"
    (concept (notebook ?n name: ?name)
      (xyz.notebook/name of: ?n is: ?name as: :text cardinality: :one))
    (concept (card ?c notebook: ?n title: ?title)
      (xyz.card/notebook of: ?c is: ?n as: :entity cardinality: :one)
      (xyz.card/title of: ?c is: ?title as: :text cardinality: :one))
    (query (card/item ?c notebook: ?n is: ?item)
      (card ?c notebook: ?n title: ?title)
      (view ?item [:li [:input {:value ?title}]]))
    (query (notebook/cards ?n is: ?view)
      (notebook ?n name: ?name)
      (card/item _ notebook: ?n is: (distinct ?items))
      (view ?view [:section [:h2 ?name] [:ul ?items]]))
    (select (notebook/cards ?n is: ?view))"#;

/// A `value` the view sets reaches what an input shows, after someone
/// typed into it, unless they are in it: then what they type stays, and
/// the attribute takes the view's value.
#[wasm_bindgen_test]
fn it_sets_an_inputs_value_unless_someone_is_typing_in_it() -> Result<(), JsValue> {
    let analysis = Analyzer::new()
        .map_err(failed)?
        .with_policies(dialog_html::policies())
        .analyze(&parse(VALUED).map_err(failed)?);
    let mut plan = None;
    for tree in &analysis.analyzed {
        if let [Step::View(found)] = compile_with(tree, &dialog_html::policies())
            .map_err(failed)?
            .as_slice()
        {
            plan = Some((**found).clone());
        }
    }
    let places = Places::of(&plan.ok_or("a view")?).map_err(failed)?;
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

/// An attribute the element or the page set on itself is its own: a Set
/// of the view's attributes leaves it, as a custom element that marks
/// itself keeps its mark when the view's title changes.
#[wasm_bindgen_test]
fn it_leaves_an_attribute_the_view_did_not_write() -> Result<(), JsValue> {
    let analysis = Analyzer::new()
        .map_err(failed)?
        .with_policies(dialog_html::policies())
        .analyze(&parse(VALUED).map_err(failed)?);
    let mut plan = None;
    for tree in &analysis.analyzed {
        if let [Step::View(found)] = compile_with(tree, &dialog_html::policies())
            .map_err(failed)?
            .as_slice()
        {
            plan = Some((**found).clone());
        }
    }
    let places = Places::of(&plan.ok_or("a view")?).map_err(failed)?;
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
    let analysis = Analyzer::new()
        .map_err(failed)?
        .with_policies(dialog_html::policies())
        .analyze(&parse(VALUED).map_err(failed)?);
    let mut plan = None;
    for tree in &analysis.analyzed {
        if let [Step::View(found)] = compile_with(tree, &dialog_html::policies())
            .map_err(failed)?
            .as_slice()
        {
            plan = Some((**found).clone());
        }
    }
    let places = Places::of(&plan.ok_or("a view")?).map_err(failed)?;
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

/// The view of `source`'s `select`, and where each chain stands in it.
fn places_of(source: &str) -> Result<Places, JsValue> {
    let analysis = Analyzer::new()
        .map_err(failed)?
        .with_policies(dialog_html::policies())
        .analyze(&parse(source).map_err(failed)?);
    for tree in &analysis.analyzed {
        if let [Step::View(found)] = compile_with(tree, &dialog_html::policies())
            .map_err(failed)?
            .as_slice()
        {
            return Places::of(found).map_err(failed);
        }
    }
    Err(failed(format!("no view: {:?}", analysis.diagnostics)))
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
        (concept (note ?n text: ?text)
          (xyz.note/text of: ?n is: ?text as: :text cardinality: :one))
        (query (note/item ?n is: ?item)
          (note ?n text: ?text)
          (view ?item [:p ?text [:br] [:img {:src "/a.png" :alt ?text}] [:input {:value ?text}] "end"]))
        (select (note/item ?n is: ?item))"#;
    let places = places_of(VOID)?;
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
        (concept (todo ?t done: ?done)
          (xyz.todo/done of: ?t is: ?done as: :boolean cardinality: :one))
        (query (todo/item ?t is: ?item)
          (todo ?t done: ?done)
          (view ?item [:input {:type "checkbox" :checked ?done}]))
        (select (todo/item ?t is: ?item))"#;
    let places = places_of(DONE)?;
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
    let places = Places::of(&plan_with(card)?).map_err(failed)?;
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
    (concept (card ?c title: ?title)
      (xyz.card/title of: ?c is: ?title as: :text cardinality: :one))
    (concept (card/rate card: ?c title: ?t stars: ?s said: ?x)
      (xyz.card.rate/card of: ?r is: ?c as: :entity in: :control cardinality: :one)
      (xyz.card.rate/title of: ?r is: ?t as: :text in: :control cardinality: :one)
      (xyz.card.rate/stars of: ?r is: ?s as: :natural in: :control cardinality: :one)
      (xyz.card.rate/said of: ?r is: ?x as: :text in: :control cardinality: :one))
    (query (card/item ?c is: ?item)
      (card ?c title: ?title)
      (view ?item
        [:button {:title ?title
                  :on/click (card/rate card: ?c title: ?title stars: 3 said: .target.value)}
          ?title]))
    (select (card/item ?c is: ?item))"#;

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
    let places = Places::of(&plan_of(RATED)?).map_err(failed)?;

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
        })
        .map_err(failed)?;

    assert_eq!(in_page, across);
    assert!(
        in_page.fields.contains(&(
            "said".into(),
            dialog_html::Field::Read {
                read: dialog_html::Datum::Text("five".into()),
                typed: Some("text".into()),
            }
        )),
        "{in_page:?}"
    );
    root.remove();
    Ok(())
}

/// The page's side of the wire runs the host's code: ops a wire host
/// recorded, sent as JSON, draw the card, and a click on it is posted
/// back as one `Fired`, JSON, under the binding the ops gave.
#[cfg(feature = "page")]
#[wasm_bindgen_test]
fn it_draws_a_stream_and_posts_a_click_from_the_page_applier() -> Result<(), JsValue> {
    use dialog_html::page::Page;
    use dialog_html::wire::{WireHost, WireOp};
    use dialog_html::{Fired, HtmlNode};
    use wasm_bindgen::closure::Closure;

    let places = Places::of(&plan_of(RATED)?).map_err(failed)?;
    let [chain] = places.chains() else {
        return Err(failed("one chain"));
    };
    let card = Value::Entity("card:1".parse().map_err(failed)?);
    let mut wired = HtmlMount::new(WireHost::new(), places.clone()).map_err(failed)?;
    let mut mount = Mount::new(places.chains().to_vec()).map_err(failed)?;
    wired
        .apply(
            &mount
                .apply(vec![Broadcast::Snapshot(LevelSnapshot {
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
                .map_err(failed)?,
        )
        .map_err(failed)?;
    let ops = wired.host_mut().take();
    let binding = ops
        .iter()
        .find_map(|op| match op {
            WireOp::Create {
                node: HtmlNode::Element { tag, events, .. },
                ..
            } if tag == "button" => events.first().map(|event| event.binding),
            _ => None,
        })
        .ok_or("the button's binding")?;

    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let root = document.create_element("div")?;
    document.body().ok_or("a body")?.append_child(&root)?;
    let posted = std::rc::Rc::new(std::cell::RefCell::new(Vec::<String>::new()));
    let into = posted.clone();
    let post = Closure::<dyn Fn(String)>::new(move |said: String| into.borrow_mut().push(said));
    let mut page = Page::new(root.clone(), post.as_ref().clone().unchecked_into())?;
    page.apply(&serde_json::to_string(&ops).map_err(failed)?)?;

    let button: HtmlElement = root
        .query_selector("button")?
        .ok_or("the button")?
        .dyn_into()?;
    assert_eq!(button.text_content().as_deref(), Some("Milk"));
    button.set_attribute("value", "five")?;
    button.click();
    let posted = posted.borrow();
    let [said] = posted.as_slice() else {
        return Err(failed(format!("one posted: {posted:?}")));
    };
    let fired: Fired = serde_json::from_str(said).map_err(failed)?;
    assert_eq!(fired.binding, binding);
    assert_eq!(fired.data, vec![dialog_html::Datum::Text("five".into())]);
    let command = wired.fired(&fired).map_err(failed)?;
    assert_eq!(command.name, "card/rate");

    let refused = page.apply(r#"[{"Begin":{"version":2}}]"#);
    assert!(refused.is_err(), "a stream in another version is refused");
    root.remove();
    Ok(())
}
