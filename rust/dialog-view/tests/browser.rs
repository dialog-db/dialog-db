//! The view element on a page: a custom element that mounts the view its
//! attributes name, on its branch, and follows the branch; mounts again
//! when an attribute changes, once for attributes set together; waits
//! while a part is absent or its branch is not open yet; says an error on
//! the page; hands its events to the page; and stops once taken out of
//! the page. Every element on a page is refreshed by the page's one tick.
//!
//! Browser only: it needs a DOM. The element's logic is tested natively
//! in `tests/element.rs`.
#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use dialog_html::HtmlError;
use dialog_notation::view::Posted;
use dialog_repository::Branch;
use dialog_view::{Library, connects, define, schedulers, set_tick};
use wasm_bindgen::JsCast as _;
use wasm_bindgen::JsValue;
use wasm_bindgen::prelude::Closure;
use wasm_bindgen_test::wasm_bindgen_test;
use web_sys::{Document, Element, HtmlElement};

#[path = "../../dialog-notation/tests/support/session.rs"]
mod session;
use session::Notebook;

wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

const NOTES: &str = r#"
    (concept (note ?n text: ?text)
      (xyz.note/text of: ?n is: ?text as: :text cardinality: :one))
    (concept (note/touch note: ?n)
      (xyz.note.touch/note of: ?c is: ?n as: :entity in: :control cardinality: :many))
    (query (note/card ?n is: ?card)
      (note ?n text: ?text)
      (view ?card [:p ?text]))
    (query (note/button ?n is: ?button)
      (note ?n text: ?text)
      (view ?button [:button {:on/click (note/touch note: ?n)} ?text]))"#;

fn failed(error: impl std::fmt::Display) -> JsValue {
    JsValue::from_str(&error.to_string())
}

async fn submit(notebook: &mut Notebook, text: &str) -> Result<(), JsValue> {
    let (_, diagnostics) = notebook.submit(text).await.map_err(failed)?;
    if diagnostics.is_empty() {
        Ok(())
    } else {
        Err(failed(format!("{diagnostics:?}")))
    }
}

/// Two branches of one repository, `here` and `there`, each holding
/// `note:1` with its own text.
async fn notebooks() -> Result<(Notebook, Notebook), JsValue> {
    let mut opened = Notebook::open_branches(&["here", "there"])
        .await
        .map_err(failed)?;
    let mut there = opened.pop().ok_or("there")?;
    let mut here = opened.pop().ok_or("here")?;
    let concept = dialog_notation::read(NOTES)
        .map_err(failed)?
        .iter()
        .filter(|form| form.head() == Some("concept"))
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    for (notebook, text) in [(&mut here, "here"), (&mut there, "there")] {
        submit(notebook, &concept).await?;
        submit(
            notebook,
            &format!(r#"(assert (note note:1 text: "{text}"))"#),
        )
        .await?;
    }
    Ok((here, there))
}

/// Branches by name, from a map a test can add to.
type Open = Rc<RefCell<BTreeMap<String, Branch>>>;

fn opener(open: &Open) -> impl Fn(&str, &str) -> Option<Branch> + use<> {
    let open = open.clone();
    move |_repo: &str, name: &str| open.borrow().get(name).cloned()
}

fn library() -> Result<Library, JsValue> {
    Library::new(NOTES, dialog_html::policies()).map_err(failed)
}

fn no_events() -> impl FnMut(&Element, Vec<Posted>) -> Result<(), HtmlError> + Clone {
    |_: &Element, _: Vec<Posted>| -> Result<(), HtmlError> { Ok(()) }
}

fn document() -> Result<Document, JsValue> {
    Ok(web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?)
}

/// An element of `tag` with `attributes`, put on the page.
fn put(tag: &str, attributes: &[(&str, &str)]) -> Result<Element, JsValue> {
    let document = document()?;
    let element = document.create_element(tag)?;
    for (name, value) in attributes {
        element.set_attribute(name, value)?;
    }
    document.body().ok_or("a body")?.append_child(&element)?;
    Ok(element)
}

/// Wait, a tick at a time, until `holds`; refused after about three
/// seconds, saying `what`.
async fn until(what: &str, holds: impl Fn() -> bool) -> Result<(), JsValue> {
    for _ in 0..300 {
        if holds() {
            return Ok(());
        }
        dialog_view::sleep(10).await?;
    }
    Err(failed(format!("never: {what}")))
}

fn state(element: &Element) -> Option<String> {
    element.get_attribute("data-state")
}

#[wasm_bindgen_test]
async fn it_mounts_follows_remounts_waits_and_stops() -> Result<(), JsValue> {
    let (here, mut there) = notebooks().await?;
    let open: Open = Rc::default();
    open.borrow_mut().insert("here".into(), here.branch.clone());
    open.borrow_mut()
        .insert("there".into(), there.branch.clone());
    define(
        "dialog-view-one",
        library()?,
        opener(&open),
        there.operator.clone(),
        no_events(),
    )
    .map_err(failed)?;
    set_tick(10);
    let card = [
        ("name", "note/card"),
        ("entity", "note:1"),
        ("repo", "notes"),
    ];
    let element = put(
        "dialog-view-one",
        &[card.as_slice(), &[("branch", "there")]].concat(),
    )?;
    // A second element, on the other branch: both are refreshed by the
    // page's one tick.
    let other = put(
        "dialog-view-one",
        &[card.as_slice(), &[("branch", "here")]].concat(),
    )?;
    until("there's text drawn", || {
        element.inner_html() == "<p>there</p>"
    })
    .await?;
    until("here's text drawn beside it", || {
        other.inner_html() == "<p>here</p>"
    })
    .await?;
    assert_eq!(state(&element).as_deref(), Some("ready"));
    assert_eq!(schedulers(), 1, "one tick for the page");
    other.remove();

    // The branch moves: the element follows it.
    submit(&mut there, r#"(assert (note note:1 text: "moved"))"#).await?;
    until("the move drawn", || element.inner_html() == "<p>moved</p>").await?;

    // Another branch named: mounted again on it, from a snapshot.
    element.set_attribute("branch", "here")?;
    until("here's text drawn", || {
        element.inner_html() == "<p>here</p>"
    })
    .await?;

    // No branch: it waits, drawing nothing.
    element.remove_attribute("branch")?;
    until("waiting", || state(&element).as_deref() == Some("waiting")).await?;
    assert_eq!(element.inner_html(), "");

    // Taken out of the page after mounting again: it stops, and a commit
    // after does not reach it.
    element.set_attribute("branch", "there")?;
    until("mounted again", || element.inner_html() == "<p>moved</p>").await?;
    element.remove();
    until("stopped", || state(&element).as_deref() == Some("stopped")).await?;
    submit(&mut there, r#"(assert (note note:1 text: "after"))"#).await?;
    dialog_view::sleep(100).await?;
    assert_eq!(
        element.inner_html(),
        "<p>moved</p>",
        "a stopped element draws nothing"
    );
    until("the tick ends with no element left", || schedulers() == 0).await?;
    Ok(())
}

/// The four attributes an outer view sets one after another on an element
/// already on the page mount it once, not once each.
#[wasm_bindgen_test]
async fn it_mounts_once_for_attributes_set_together() -> Result<(), JsValue> {
    let (here, there) = notebooks().await?;
    let open: Open = Rc::default();
    open.borrow_mut()
        .insert("there".into(), there.branch.clone());
    define(
        "dialog-view-two",
        library()?,
        opener(&open),
        here.operator.clone(),
        no_events(),
    )
    .map_err(failed)?;
    set_tick(10);
    let element = put("dialog-view-two", &[])?;
    until("waiting with no attribute", || {
        state(&element).as_deref() == Some("waiting")
    })
    .await?;
    let before = connects();
    for (name, value) in [
        ("name", "note/card"),
        ("entity", "note:1"),
        ("repo", "notes"),
        ("branch", "there"),
    ] {
        element.set_attribute(name, value)?;
    }
    until("drawn", || element.inner_html() == "<p>there</p>").await?;
    assert_eq!(connects() - before, 1, "one connect for four attributes");
    element.remove();
    Ok(())
}

/// An element whose branch is named but not open yet waits, and mounts
/// once the page can open it.
#[wasm_bindgen_test]
async fn it_waits_for_a_branch_not_open_yet() -> Result<(), JsValue> {
    let (here, there) = notebooks().await?;
    let open: Open = Rc::default();
    define(
        "dialog-view-three",
        library()?,
        opener(&open),
        here.operator.clone(),
        no_events(),
    )
    .map_err(failed)?;
    set_tick(10);
    let element = put(
        "dialog-view-three",
        &[
            ("name", "note/card"),
            ("entity", "note:1"),
            ("repo", "notes"),
            ("branch", "there"),
        ],
    )?;
    until("waiting for its branch", || {
        state(&element).as_deref() == Some("waiting")
    })
    .await?;
    open.borrow_mut()
        .insert("there".into(), there.branch.clone());
    until("drawn once open", || element.inner_html() == "<p>there</p>").await?;
    assert_eq!(state(&element).as_deref(), Some("ready"));
    element.remove();
    Ok(())
}

/// An element that cannot mount says why on the page: in `data-error`,
/// and in a `dialog-view-error` event that bubbles to the page.
#[wasm_bindgen_test]
async fn it_says_an_error_on_the_page() -> Result<(), JsValue> {
    let (here, there) = notebooks().await?;
    let open: Open = Rc::default();
    open.borrow_mut()
        .insert("there".into(), there.branch.clone());
    define(
        "dialog-view-four",
        library()?,
        opener(&open),
        here.operator.clone(),
        no_events(),
    )
    .map_err(failed)?;
    set_tick(10);
    let heard: Rc<RefCell<Vec<String>>> = Rc::default();
    let listener = {
        let heard = heard.clone();
        Closure::<dyn FnMut(web_sys::CustomEvent)>::new(move |event: web_sys::CustomEvent| {
            heard
                .borrow_mut()
                .push(event.detail().as_string().unwrap_or_default());
        })
    };
    let body = document()?.body().ok_or("a body")?;
    body.add_event_listener_with_callback("dialog-view-error", listener.as_ref().unchecked_ref())?;
    let element = put(
        "dialog-view-four",
        &[
            ("name", "Note/Card"),
            ("entity", "note:1"),
            ("repo", "notes"),
            ("branch", "there"),
        ],
    )?;
    until("an error", || state(&element).as_deref() == Some("error")).await?;
    let said = element.get_attribute("data-error").unwrap_or_default();
    assert!(said.contains("Note/Card"), "{said}");
    assert_eq!(heard.borrow().as_slice(), [said]);
    body.remove_event_listener_with_callback(
        "dialog-view-error",
        listener.as_ref().unchecked_ref(),
    )?;
    element.remove();
    Ok(())
}

/// Each element of a mounted view that binds an event is handed to the
/// page's `events` with its bindings, and the listener the page attaches
/// there hears a click.
#[wasm_bindgen_test]
async fn it_hands_each_events_binding_to_the_page() -> Result<(), JsValue> {
    let (here, there) = notebooks().await?;
    let open: Open = Rc::default();
    open.borrow_mut()
        .insert("there".into(), there.branch.clone());
    let handed: Rc<RefCell<Vec<(Element, Vec<Posted>)>>> = Rc::default();
    let clicked: Rc<RefCell<Vec<String>>> = Rc::default();
    let events = {
        let handed = handed.clone();
        let clicked = clicked.clone();
        move |element: &Element, bindings: Vec<Posted>| -> Result<(), HtmlError> {
            for binding in &bindings {
                let clicked = clicked.clone();
                let command = binding.command.clone();
                let listener = Closure::<dyn FnMut()>::new(move || {
                    clicked.borrow_mut().push(command.clone());
                });
                element
                    .add_event_listener_with_callback(
                        &binding.kind,
                        listener.as_ref().unchecked_ref(),
                    )
                    .map_err(|_| HtmlError::Host("listen".into()))?;
                listener.forget();
            }
            handed.borrow_mut().push((element.clone(), bindings));
            Ok(())
        }
    };
    define(
        "dialog-view-five",
        library()?,
        opener(&open),
        here.operator.clone(),
        events,
    )
    .map_err(failed)?;
    set_tick(10);
    let element = put(
        "dialog-view-five",
        &[
            ("name", "note/button"),
            ("entity", "note:1"),
            ("repo", "notes"),
            ("branch", "there"),
        ],
    )?;
    until("drawn", || element.inner_html() == "<button>there</button>").await?;
    let button: HtmlElement = element
        .query_selector("button")?
        .ok_or("the button")?
        .dyn_into()?;
    {
        let handed = handed.borrow();
        let [(bound, bindings)] = handed.as_slice() else {
            return Err(failed(format!("one element handed: {}", handed.len())));
        };
        assert!(bound.is_same_node(Some(&button)), "the button itself");
        assert!(element.contains(Some(bound)), "inside the element");
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0].kind, "click");
        assert_eq!(bindings[0].command, "note/touch");
    }
    button.click();
    assert_eq!(clicked.borrow().as_slice(), ["note/touch".to_string()]);
    element.remove();
    Ok(())
}

/// A new element is mounted and drawn at once, not at the next tick: with
/// a tick of five seconds, it paints well within one.
#[wasm_bindgen_test]
async fn it_draws_a_new_element_without_waiting_for_the_tick() -> Result<(), JsValue> {
    let (here, there) = notebooks().await?;
    let open: Open = Rc::default();
    open.borrow_mut()
        .insert("there".into(), there.branch.clone());
    define(
        "dialog-view-six",
        library()?,
        opener(&open),
        here.operator.clone(),
        no_events(),
    )
    .map_err(failed)?;
    // No loop left from another test, still on a short tick.
    until("no loop running", || schedulers() == 0).await?;
    set_tick(5000);
    let started = js_sys::Date::now();
    let element = put(
        "dialog-view-six",
        &[
            ("name", "note/card"),
            ("entity", "note:1"),
            ("repo", "notes"),
            ("branch", "there"),
        ],
    )?;
    let drawn = until("drawn", || element.inner_html() == "<p>there</p>").await;
    let took = js_sys::Date::now() - started;
    set_tick(10);
    drawn?;
    assert!(took < 1000.0, "drawn in {took} ms, the tick being 5000");
    element.remove();
    Ok(())
}
