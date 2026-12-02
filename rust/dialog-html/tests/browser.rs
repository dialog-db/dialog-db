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
use web_sys::{Element, HtmlInputElement};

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
    let analysis = Analyzer::new()
        .map_err(failed)?
        .with_policies(dialog_html::policies())
        .analyze(&parse(NOTEBOOKS).map_err(failed)?);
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
    let host = BrowserHost::new(root.clone(), |_: &Element, _| Ok(())).map_err(failed)?;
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
    let host = BrowserHost::new(root.clone(), |_: &Element, _| Ok(())).map_err(failed)?;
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
    let host = BrowserHost::new(root.clone(), |_: &Element, _| Ok(())).map_err(failed)?;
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
    let host = BrowserHost::new(root.clone(), |_: &Element, _| Ok(())).map_err(failed)?;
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
    let host = BrowserHost::new(root.clone(), |_: &Element, _| Ok(())).map_err(failed)?;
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
    let host = BrowserHost::new(root.clone(), |_: &Element, _| Ok(())).map_err(failed)?;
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
