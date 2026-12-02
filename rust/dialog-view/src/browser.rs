//! The view element as a custom element of a page.
//!
//! [`define`] defines a custom element by its tag. Each element of it:
//! - mounts the view its `name`, `entity`, `branch` and `repo` attributes
//!   name, over a [`BrowserHost`] on itself;
//! - follows the branch;
//! - mounts again, from a snapshot, when one of those attributes changes;
//! - stops once taken out of the page, dropping its subscription.
//!
//! **One tick for the page.** Nothing tells a page that a branch moved:
//! a branch's level subscriptions are pulled, and no notification in
//! `dialog-repository` reaches them. So every element on the page is
//! refreshed by the page's one scheduler, a loop that sleeps
//! [`set_tick`]'s period and then refreshes each element in turn. A
//! refresh of an element whose branch stood still is a comparison of two
//! stamps, so N elements cost N comparisons a tick. There is never a
//! timer per element.
//!
//! The page's callbacks only say what they want, a connect or a
//! disconnect, and wake the loop, which applies it between refreshes. So
//! an element is never mounted twice at once, nor cleared while a
//! refresh draws into it. What a callback asks is applied on the next
//! microtask, after the script that asked, and what it mounts is drawn
//! then: a new element paints at once, and only a refresh of what was
//! mounted before waits for the tick. The loop ends when no element is
//! left, and starts again with the next.
//!
//! An element says where it stands in its own `data-state` attribute,
//! which the outer view does not write:
//! - `waiting`: a part it needs is absent, or its branch is named and
//!   not open yet, which the loop tries again each tick;
//! - `ready`: mounted and drawn;
//! - `stopped`: taken out of the page;
//! - `error`: it could not mount, or a frame failed. The message is in
//!   its `data-error`, in a bubbling `dialog-view-error` event whose
//!   detail it is, and on the console. The element then holds nothing
//!   until an attribute changes or it is connected again.
//!
//! Attributes an outer view sets one after another, before the next tick,
//! mount the element once: the loop takes the last thing asked of each
//! element.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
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

/// A mounted element as the loop holds it, its environment erased.
trait Refresh {
    fn refresh(&mut self) -> Pin<Box<dyn Future<Output = Result<bool, ElementError>> + '_>>;
}

/// One element's view and what it reads through.
struct Mounted<E, F>
where
    E: Reader,
    F: FnMut(&Element, Vec<Posted>) -> Result<(), HtmlError>,
{
    view: ViewElement<BrowserHost<F>>,
    setup: Rc<Setup<E>>,
}

impl<E, F> Refresh for Mounted<E, F>
where
    E: Reader + 'static,
    F: FnMut(&Element, Vec<Posted>) -> Result<(), HtmlError> + 'static,
{
    fn refresh(&mut self) -> Pin<Box<dyn Future<Output = Result<bool, ElementError>> + '_>> {
        Box::pin(self.view.refresh(&self.setup.env))
    }
}

/// What every element of one tag reads through.
struct Setup<E> {
    env: E,
}

/// Connect an element of one tag: its mounted view, `None` while it
/// waits.
type Connector = Rc<dyn Fn(&Element) -> Result<Option<Box<dyn Refresh>>, ElementError>>;

/// What a page's callback asks of the loop.
enum Wanted {
    Connect(Connector),
    Disconnect,
}

thread_local! {
    /// What the callbacks asked since the loop last looked, in order.
    static WANTED: RefCell<Vec<(Element, Wanted)>> = const { RefCell::new(Vec::new()) };
    /// How many loops run: one at most.
    static RUNNING: Cell<usize> = const { Cell::new(0) };
    /// The page's tick, in milliseconds.
    static TICK: Cell<i32> = const { Cell::new(100) };
    /// What ends the loop's wait early, while it waits.
    static WAKE: RefCell<Option<js_sys::Function>> = const { RefCell::new(None) };
    /// How many connects the loop has run.
    static CONNECTS: Cell<usize> = const { Cell::new(0) };
}

/// How many connects the page's loop has run, each a mount attempted:
/// attributes set together count one.
pub fn connects() -> usize {
    CONNECTS.with(Cell::get)
}

/// Run `connector` on `element`, counting it.
fn connect(
    connector: &Connector,
    element: &Element,
) -> Result<Option<Box<dyn Refresh>>, ElementError> {
    CONNECTS.with(|count| count.set(count.get() + 1));
    connector(element)
}

/// What the callbacks asked, the last of each element's alone, in the
/// order those were asked: attributes set one after another mount once.
fn asked() -> Vec<(Element, Wanted)> {
    let all = WANTED.with(|asked| std::mem::take(&mut *asked.borrow_mut()));
    let mut last: Vec<(Element, Wanted)> = Vec::new();
    for (element, wanted) in all {
        last.retain(|(held, _)| !held.is_same_node(Some(&element)));
        last.push((element, wanted));
    }
    last
}

/// Set the page's one tick: how long the loop sleeps between refreshes
/// of every element. 100 milliseconds unless set.
pub fn set_tick(milliseconds: i32) {
    TICK.with(|tick| tick.set(milliseconds.max(0)));
    wake();
}

/// How many loops refresh the page's elements: one while any element is
/// connected or wanted, none otherwise.
pub fn schedulers() -> usize {
    RUNNING.with(Cell::get)
}

/// Ask the loop for `wanted` under `element`, starting the loop if it
/// is not running.
fn want(element: Element, wanted: Wanted) {
    WANTED.with(|asked| asked.borrow_mut().push((element, wanted)));
    start();
    wake();
}

/// Start the page's loop, unless one runs.
fn start() {
    if RUNNING.with(Cell::get) == 0 {
        RUNNING.with(|running| running.set(1));
        spawn_local(run());
    }
}

/// The page's loop: at each tick, apply what was asked, then refresh
/// every mounted element in turn. It ends when no element is left.
async fn run() {
    let mut mounted: Vec<(Element, Box<dyn Refresh>)> = Vec::new();
    // Elements whose branch is named but not open yet, tried again each
    // tick.
    let mut retrying: Vec<(Element, Connector)> = Vec::new();
    let mut ticked = js_sys::Date::now();
    loop {
        let due = js_sys::Date::now() - ticked >= f64::from(TICK.with(Cell::get));
        // What was asked is applied at once, and what it mounts drawn at
        // once; only a refresh of what was mounted before waits for the
        // tick.
        let mut connecting: Vec<(Element, Connector)> = Vec::new();
        for (element, wanted) in asked() {
            // What it held goes first, its subscription with it.
            mounted.retain(|(held, _)| !held.is_same_node(Some(&element)));
            retrying.retain(|(held, _)| !held.is_same_node(Some(&element)));
            match wanted {
                Wanted::Disconnect => say(&element, "stopped"),
                Wanted::Connect(connector) => connecting.push((element, connector)),
            }
        }
        if due {
            connecting.append(&mut retrying);
        }
        let mut fresh: Vec<(Element, Box<dyn Refresh>)> = Vec::new();
        for (element, connector) in connecting {
            match connect(&connector, &element) {
                Ok(Some(view)) => fresh.push((element, view)),
                Ok(None) => say(&element, "waiting"),
                Err(ElementError::NoBranch { .. }) => {
                    say(&element, "waiting");
                    retrying.push((element, connector));
                }
                Err(error) => failed(&element, &error),
            }
        }
        let mut drawn = refresh(fresh).await;
        if due {
            mounted = refresh(mounted).await;
            ticked = js_sys::Date::now();
        }
        mounted.append(&mut drawn);
        let asked = WANTED.with(|asked| !asked.borrow().is_empty());
        if mounted.is_empty() && retrying.is_empty() && !asked {
            break;
        }
        let left = ticked + f64::from(TICK.with(Cell::get)) - js_sys::Date::now();
        if wait(left.max(0.0) as i32).await.is_err() {
            break;
        }
    }
    RUNNING.with(|running| running.set(running.get().saturating_sub(1)));
    // A callback that asked after the last look starts the loop again.
    if WANTED.with(|asked| !asked.borrow().is_empty()) {
        start();
    }
}

/// Refresh each of `mounted` in turn: those that did not fail.
async fn refresh(mounted: Vec<(Element, Box<dyn Refresh>)>) -> Vec<(Element, Box<dyn Refresh>)> {
    let mut kept = Vec::with_capacity(mounted.len());
    for (element, mut view) in mounted {
        match view.refresh().await {
            Ok(drew) => {
                if drew {
                    let _ = element.remove_attribute("data-error");
                    say(&element, "ready");
                }
                kept.push((element, view));
            }
            Err(error) => failed(&element, &error),
        }
    }
    kept
}

/// Wait `milliseconds`, or until a callback asks something of the loop
/// ([`wake`]), whichever comes first.
async fn wait(milliseconds: i32) -> Result<(), JsValue> {
    if WANTED.with(|asked| !asked.borrow().is_empty()) {
        return Ok(());
    }
    let window = web_sys::window().ok_or("no window")?;
    let mut scheduled = Ok(0);
    let promise = js_sys::Promise::new(&mut |resolve, _| {
        scheduled =
            window.set_timeout_with_callback_and_timeout_and_arguments_0(&resolve, milliseconds);
        WAKE.with(|wake| *wake.borrow_mut() = Some(resolve));
    });
    scheduled?;
    let waited = JsFuture::from(promise).await.map(|_| ());
    WAKE.with(|wake| wake.borrow_mut().take());
    waited
}

/// End the loop's wait now: it runs on the next microtask, after the
/// script that asked, so what that script asks together is applied
/// together.
fn wake() {
    if let Some(resolve) = WAKE.with(|wake| wake.borrow_mut().take()) {
        let _ = resolve.call0(&JsValue::NULL);
    }
}

fn say(element: &Element, state: &str) {
    let _ = element.set_attribute("data-state", state);
}

/// Say `error` on the page: in the element's `data-error`, in a
/// `dialog-view-error` event that bubbles from it with the message as its
/// detail, and on the console. The element then holds nothing until an
/// attribute changes or it is connected again.
fn failed(element: &Element, error: &ElementError) {
    let message = error.to_string();
    web_sys::console::error_1(&JsValue::from_str(&message));
    let _ = element.set_attribute("data-error", &message);
    say(element, "error");
    let init = web_sys::CustomEventInit::new();
    init.set_bubbles(true);
    init.set_detail(&JsValue::from_str(&message));
    if let Ok(event) = web_sys::CustomEvent::new_with_event_init_dict("dialog-view-error", &init) {
        let _ = element.dispatch_event(&event);
    }
}

/// Define the custom element `tag`, whose elements mount views of
/// `library` on `branches`, read through `env`, posting their events to
/// `events`. Every element is refreshed by the page's one tick
/// ([`set_tick`]). A tag already defined is refused.
pub fn define<B, E, F>(
    tag: &str,
    library: Library,
    branches: B,
    env: E,
    events: F,
) -> Result<(), ElementError>
where
    B: Branches + 'static,
    E: Reader + 'static,
    F: FnMut(&Element, Vec<Posted>) -> Result<(), HtmlError> + Clone + 'static,
{
    let setup = Rc::new(Setup { env });
    let connector: Connector = Rc::new(move |element: &Element| {
        // Its subtree is its own: what a mount it replaces drew goes.
        element.set_text_content(None);
        let attributes = Attributes {
            view: element.get_attribute("name"),
            entity: element.get_attribute("entity"),
            branch: element.get_attribute("branch"),
            repo: element.get_attribute("repo"),
        };
        let host = BrowserHost::new(element.clone(), events.clone())?;
        let view = ViewElement::connect(&library, &attributes, &branches, host)?;
        if !view.mounted() {
            return Ok(None);
        }
        Ok(Some(Box::new(Mounted {
            view,
            setup: setup.clone(),
        }) as Box<dyn Refresh>))
    });
    let connected = Closure::<dyn FnMut(Element)>::new(move |element: Element| {
        want(element, Wanted::Connect(connector.clone()));
    });
    let disconnected = Closure::<dyn FnMut(Element)>::new(|element: Element| {
        want(element, Wanted::Disconnect);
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
