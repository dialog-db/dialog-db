//! The view element on a page: a custom element that mounts the view its
//! attributes name, on its branch, and follows the branch; mounts again
//! when an attribute changes; waits while a part is absent; and stops
//! once taken out of the page. Every element on a page is refreshed by
//! the page's one tick.
//!
//! Browser only: it needs a DOM. The element's logic is tested natively
//! in `tests/element.rs`.
#![cfg(all(target_arch = "wasm32", target_os = "unknown"))]

use dialog_html::HtmlError;
use dialog_notation::view::Posted;
use dialog_repository::Branch;
use dialog_view::{Library, define, schedulers, set_tick};
use wasm_bindgen::JsValue;
use wasm_bindgen_test::wasm_bindgen_test;
use web_sys::Element;

#[path = "../../dialog-notation/tests/support/session.rs"]
mod session;
use session::Notebook;

wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_browser);

const NOTES: &str = r#"
    (concept (note ?n text: ?text)
      (xyz.note/text of: ?n is: ?text as: :text cardinality: :one))
    (query (note/card ?n is: ?card)
      (note ?n text: ?text)
      (view ?card [:p ?text]))"#;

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

#[wasm_bindgen_test]
async fn it_mounts_follows_remounts_waits_and_stops() -> Result<(), JsValue> {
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
    let (here_branch, there_branch) = (here.branch.clone(), there.branch.clone());
    let branches = move |_repo: &str, name: &str| -> Option<Branch> {
        match name {
            "here" => Some(here_branch.clone()),
            "there" => Some(there_branch.clone()),
            _ => None,
        }
    };
    define(
        "dialog-view-test",
        Library::new(NOTES, dialog_html::policies()).map_err(failed)?,
        branches,
        there.operator.clone(),
        |_: &Element, _: Vec<Posted>| -> Result<(), HtmlError> { Ok(()) },
    )
    .map_err(failed)?;
    set_tick(10);

    let document = web_sys::window()
        .and_then(|window| window.document())
        .ok_or("a document")?;
    let body = document.body().ok_or("a body")?;
    let element = document.create_element("dialog-view-test")?;
    for (name, value) in [
        ("name", "note/card"),
        ("entity", "note:1"),
        ("repo", "notes"),
        ("branch", "there"),
    ] {
        element.set_attribute(name, value)?;
    }
    body.append_child(&element)?;
    // A second element, on the other branch: both are refreshed by the
    // page's one tick.
    let other = document.create_element("dialog-view-test")?;
    for (name, value) in [
        ("name", "note/card"),
        ("entity", "note:1"),
        ("repo", "notes"),
        ("branch", "here"),
    ] {
        other.set_attribute(name, value)?;
    }
    body.append_child(&other)?;
    until("there's text drawn", || {
        element.inner_html() == "<p>there</p>"
    })
    .await?;
    until("here's text drawn beside it", || {
        other.inner_html() == "<p>here</p>"
    })
    .await?;
    assert_eq!(
        element.get_attribute("data-state").as_deref(),
        Some("ready")
    );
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
    until("waiting", || {
        element.get_attribute("data-state").as_deref() == Some("waiting")
    })
    .await?;
    assert_eq!(element.inner_html(), "");

    // Taken out of the page after mounting again: it stops, and a commit
    // after does not reach it.
    element.set_attribute("branch", "there")?;
    until("mounted again", || element.inner_html() == "<p>moved</p>").await?;
    element.remove();
    until("stopped", || {
        element.get_attribute("data-state").as_deref() == Some("stopped")
    })
    .await?;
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
