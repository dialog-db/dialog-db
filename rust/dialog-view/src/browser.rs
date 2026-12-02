//! The view element as a custom element of a page.
//!
//! [`define`] defines a custom element by its tag. Each element of it:
//! - mounts the view its `name`, `entity`, `branch` and `repo` attributes
//!   name, over a [`BrowserHost`] on itself;
//! - follows the branch, refreshing every `every` milliseconds;
//! - mounts again, from a snapshot, when one of those attributes changes;
//! - stops once taken out of the page, dropping its subscription.
//!
//! It says where it stands in its own `data-state` attribute, which the
//! outer view does not write:
//! - `waiting`: a part it needs is absent;
//! - `ready`: mounted and drawn;
//! - `stopped`: taken out of the page;
//! - `error`: a frame failed, said on the console.
//!
//! A mount that starts again waits for the one it replaces to finish, so
//! two never draw under one element.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use dialog_html::{BrowserHost, HtmlError};
use dialog_notation::live::Reader;
use dialog_notation::view::Posted;
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, spawn_local};
use web_sys::Element;

use super::{Attributes, Branches, ElementError, Library, ViewElement};

#[wasm_bindgen(inline_js = r#"
export function define_element(tag, connected, disconnected) {
  if (customElements.get(tag)) { return false; }
  customElements.define(tag, class extends HTMLElement {
    static get observedAttributes() { return ['name', 'entity', 'branch', 'repo']; }
    connectedCallback() { connected(this); }
    disconnectedCallback() { disconnected(this); }
    attributeChangedCallback() { if (this.isConnected) { connected(this); } }
  });
  return true;
}
"#)]
extern "C" {
    fn define_element(
        tag: &str,
        connected: &Closure<dyn FnMut(Element)>,
        disconnected: &Closure<dyn FnMut(Element)>,
    ) -> bool;
}

/// Wait `milliseconds` on the page's timer.
pub async fn sleep(milliseconds: i32) -> Result<(), JsValue> {
    let window = web_sys::window().ok_or("no window")?;
    let mut scheduled = Ok(0);
    let promise = js_sys::Promise::new(&mut |resolve, _| {
        scheduled =
            window.set_timeout_with_callback_and_timeout_and_arguments_0(&resolve, milliseconds);
    });
    scheduled?;
    JsFuture::from(promise).await.map(|_| ())
}

/// What every element of one tag is given.
struct Setup<B, E, F> {
    library: Library,
    branches: B,
    env: E,
    events: F,
    every: i32,
}

/// A mount running under an element: told to stop, and saying when it
/// has.
struct Run {
    element: Element,
    stop: Rc<Cell<bool>>,
    done: Rc<Cell<bool>>,
}

thread_local! {
    static RUNNING: RefCell<Vec<Run>> = const { RefCell::new(Vec::new()) };
}

/// Tell the mount under `element` to stop, if one runs: what says when
/// it has.
fn stop(element: &Element) -> Option<Rc<Cell<bool>>> {
    RUNNING.with(|running| {
        let mut running = running.borrow_mut();
        let at = running
            .iter()
            .position(|run| run.element.is_same_node(Some(element)))?;
        let run = running.remove(at);
        run.stop.set(true);
        Some(run.done)
    })
}

/// Define the custom element `tag`, whose elements mount views of
/// `library` on `branches`, read through `env`, posting their events to
/// `events`, and refreshing every `every` milliseconds. A tag already
/// defined is refused.
pub fn define<B, E, F>(
    tag: &str,
    library: Library,
    branches: B,
    env: E,
    events: F,
    every: i32,
) -> Result<(), ElementError>
where
    B: Branches + 'static,
    E: Reader + 'static,
    F: FnMut(&Element, Vec<Posted>) -> Result<(), HtmlError> + Clone + 'static,
{
    let setup = Rc::new(Setup {
        library,
        branches,
        env,
        events,
        every,
    });
    let connected = Closure::<dyn FnMut(Element)>::new(move |element: Element| {
        connect(element, setup.clone());
    });
    let disconnected = Closure::<dyn FnMut(Element)>::new(|element: Element| {
        stop(&element);
    });
    if !define_element(tag, &connected, &disconnected) {
        return Err(ElementError::Html(HtmlError::Host(format!(
            "define <{tag}>, which the page has already"
        ))));
    }
    // The page keeps the class, and the class these callbacks.
    connected.forget();
    disconnected.forget();
    Ok(())
}

/// Start a mount under `element`, once the one it replaces has finished.
fn connect<B, E, F>(element: Element, setup: Rc<Setup<B, E, F>>)
where
    B: Branches + 'static,
    E: Reader + 'static,
    F: FnMut(&Element, Vec<Posted>) -> Result<(), HtmlError> + Clone + 'static,
{
    let previous = stop(&element);
    let halt = Rc::new(Cell::new(false));
    let done = Rc::new(Cell::new(false));
    RUNNING.with(|running| {
        running.borrow_mut().push(Run {
            element: element.clone(),
            stop: halt.clone(),
            done: done.clone(),
        });
    });
    spawn_local(async move {
        if let Some(previous) = previous {
            while !previous.get() {
                if sleep(0).await.is_err() {
                    break;
                }
            }
        }
        if !halt.get() {
            let state = match run(&element, &setup, &halt).await {
                Ok(state) => state,
                Err(error) => {
                    web_sys::console::error_1(&JsValue::from_str(&error.to_string()));
                    "error"
                }
            };
            let _ = element.set_attribute("data-state", state);
        }
        done.set(true);
    });
}

/// Mount the view under `element` and follow its branch until told to
/// stop: the state it ends in.
async fn run<B, E, F>(
    element: &Element,
    setup: &Setup<B, E, F>,
    halt: &Rc<Cell<bool>>,
) -> Result<&'static str, ElementError>
where
    B: Branches,
    E: Reader,
    F: FnMut(&Element, Vec<Posted>) -> Result<(), HtmlError> + Clone + 'static,
{
    // Its subtree is its own: what a mount it replaces drew goes.
    element.set_text_content(None);
    let attributes = Attributes {
        view: element.get_attribute("name"),
        entity: element.get_attribute("entity"),
        branch: element.get_attribute("branch"),
        repo: element.get_attribute("repo"),
    };
    let host = BrowserHost::new(element.clone(), setup.events.clone())?;
    let mut view = ViewElement::connect(&setup.library, &attributes, &setup.branches, host)?;
    if !view.mounted() {
        return Ok("waiting");
    }
    view.refresh(&setup.env).await?;
    let _ = element.set_attribute("data-state", "ready");
    let every = setup.every;
    view.follow(&setup.env, || {
        let halt = halt.clone();
        async move { sleep(every).await.is_ok() && !halt.get() }
    })
    .await?;
    drop(view.disconnect());
    Ok("stopped")
}
