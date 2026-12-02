use std::cell::RefCell;
use std::rc::Rc;

use wasm_bindgen::closure::Closure;
use wasm_bindgen::{JsCast as _, JsValue};
use web_sys::{
    Document, Element, Event, HtmlElement, HtmlInputElement, HtmlOptionElement,
    HtmlTextAreaElement, Node,
};

use super::{Binding, Datum, Fired, HtmlError, HtmlHost, HtmlNode, Property, Read};

/// Mounts trusted notation view edits into a real browser element.
///
/// Each event an element binds is listened for here. When it fires, what
/// its binding reads is read off the event and queued as a [`Fired`],
/// and the `wake` the host was made with is called. The embedder takes
/// the queue with [`take_fired`](Self::take_fired) and gives each to
/// [`HtmlMount::fired`](crate::HtmlMount::fired), as it would each
/// `Fired` a page sent over a wire: one path either way.
///
/// A move places the node the page holds. Where the page has
/// `moveBefore`, the node is moved without leaving the document, and
/// keeps its state as far as the page does. Chromium 144 keeps a text
/// field's value but loses its selection; Chrome 158 keeps that, but
/// loses the selection in a `contenteditable`. Without `moveBefore`, the
/// node is taken out and put back, the same node, with what it holds and
/// a field's value.
///
/// On either path, what a person was doing inside the node is given back
/// where the move lost it, and nothing is set where it did not:
/// - the focus, on whatever element inside the node had it: a field, a
///   button, a link, anything focusable;
/// - a focused text field's selection, its direction with it;
/// - how far a focused `<textarea>` is scrolled, which taking it out
///   resets;
/// - the page's selection in a focused `contenteditable`, by its anchor
///   and its focus end, so it keeps its direction; only where both ends
///   are still inside the node moved.
///
/// Deliberately not given back:
/// - the selection of a field that is not focused: nothing shows it, and
///   focusing the field again places the caret anew;
/// - an IME composition in progress. Taking the node out ends it, and how
///   `moveBefore` treats one is untested. A move that arrives mid
///   composition can break what is being composed; deferring a move until
///   `compositionend` would close that, and is not built.
///
/// Other state the page's removal steps end, without `moveBefore`, is not
/// given back either:
/// - a playing `<audio>` or `<video>`, which pauses;
/// - an `<iframe>`, whose document is loaded again;
/// - a popover or a modal `<dialog>` shown, which closes;
/// - fullscreen on the node;
/// - pointer capture;
/// - CSS animations and transitions, which start again;
/// - the scroll position of anything else that scrolls inside the node.
///
/// What is given back is tested on both paths (`tests/browser.rs`).
pub struct BrowserHost {
    root: Element,
    document: Document,
    /// What fired and was not taken yet.
    fired: Rc<RefCell<Vec<Fired>>>,
    /// Where what fires goes: into `fired`, waking the embedder, or
    /// straight on, for a page that sends it over a wire.
    deliver: Rc<dyn Fn(Fired)>,
    /// Whether a move uses `moveBefore` where the page has it.
    move_in_place: bool,
    /// The nodes made and not yet under the root: a row being built, and
    /// until the next node is placed under the root, what a draw that
    /// failed made.
    fresh: Vec<Node>,
}

impl BrowserHost {
    /// Use an empty element as the mount point; `wake` is called each
    /// time a bound event fires.
    pub fn new(root: Element, wake: impl Fn() + 'static) -> Result<Self, HtmlError> {
        let fired: Rc<RefCell<Vec<Fired>>> = Rc::new(RefCell::new(Vec::new()));
        let queue = fired.clone();
        Self::delivering(
            root,
            fired,
            Rc::new(move |one| {
                queue.borrow_mut().push(one);
                wake();
            }),
        )
    }

    /// Use an empty element as the mount point, giving what fires to
    /// `send` as it fires: a page applier's, which sends it on.
    #[cfg(feature = "page")]
    pub(crate) fn sending(
        root: Element,
        send: impl Fn(Fired) + 'static,
    ) -> Result<Self, HtmlError> {
        Self::delivering(root, Rc::new(RefCell::new(Vec::new())), Rc::new(send))
    }

    fn delivering(
        root: Element,
        fired: Rc<RefCell<Vec<Fired>>>,
        deliver: Rc<dyn Fn(Fired)>,
    ) -> Result<Self, HtmlError> {
        if root.has_child_nodes() {
            return Err(HtmlError::Host("mount on a root that is not empty".into()));
        }
        let document = root
            .owner_document()
            .ok_or_else(|| HtmlError::Host("mount on a root with no document".into()))?;
        Ok(Self {
            root,
            document,
            fired,
            deliver,
            move_in_place: true,
            fresh: Vec::new(),
        })
    }

    /// This host, moving a node by taking it out and putting it back
    /// even where the page has `moveBefore`: the path of a page without
    /// it, which a test takes on any page.
    pub fn without_move_before(mut self) -> Self {
        self.move_in_place = false;
        self
    }

    /// The mount root.
    #[cfg(feature = "page")]
    pub(crate) fn root(&self) -> &Element {
        &self.root
    }

    /// What fired since the last take, in the order it fired.
    pub fn take_fired(&mut self) -> Vec<Fired> {
        std::mem::take(&mut *self.fired.borrow_mut())
    }

    /// Listen for `element`'s events as `bindings` say, the listeners it
    /// had taken off first. The listeners are kept on the element, under
    /// a property of the host's own.
    fn listen(&self, element: &Element, bindings: Vec<Binding>) -> Result<(), HtmlError> {
        let key = JsValue::from_str(LISTENERS);
        let had = js_sys::Reflect::get(element, &key).map_err(dom)?;
        if let Some(had) = had.dyn_ref::<js_sys::Array>() {
            for pair in had.iter() {
                let pair: js_sys::Array = pair.unchecked_into();
                let (Some(kind), Some(listener)) = (
                    pair.get(0).as_string(),
                    pair.get(1).dyn_ref::<js_sys::Function>().cloned(),
                ) else {
                    continue;
                };
                element
                    .remove_event_listener_with_callback(&kind, &listener)
                    .map_err(dom)?;
            }
        }
        let listening = js_sys::Array::new();
        for binding in bindings {
            let deliver = self.deliver.clone();
            let kind = binding.kind.clone();
            let listener = Closure::<dyn Fn(Event)>::new(move |event: Event| {
                if binding.prevent_default {
                    event.prevent_default();
                }
                if binding.stop_propagation {
                    event.stop_propagation();
                }
                let data = binding
                    .reads
                    .iter()
                    .map(|read| datum(&event, read))
                    .collect();
                deliver(Fired {
                    binding: binding.binding,
                    data,
                });
            });
            // The page holds the listener, and lets it go when it is taken
            // off and the element is gone.
            let listener: js_sys::Function = listener.into_js_value().unchecked_into();
            element
                .add_event_listener_with_callback(&kind, &listener)
                .map_err(dom)?;
            listening.push(&js_sys::Array::of2(&JsValue::from_str(&kind), &listener));
        }
        js_sys::Reflect::set(element, &key, &listening).map_err(dom)?;
        Ok(())
    }
}

/// The property an element's listeners are kept under.
const LISTENERS: &str = "__dialogListeners";

/// `name` of `value`, or `undefined` where `value` is no object.
fn property(value: &JsValue, name: &str) -> JsValue {
    match value.is_object() {
        true => js_sys::Reflect::get(value, &JsValue::from_str(name)).unwrap_or(JsValue::UNDEFINED),
        false => JsValue::UNDEFINED,
    }
}

/// What `read` reads off `event`.
fn datum(event: &Event, read: &Read) -> Datum {
    let event = JsValue::from(event.clone());
    let named = |property: &Property| match property {
        Property::Value => "value",
        Property::Checked => "checked",
    };
    let value = match read {
        Read::Target(of) => property(&property(&event, "target"), named(of)),
        Read::Current(of) => property(&property(&event, "currentTarget"), named(of)),
        Read::Key => property(&event, "key"),
        Read::Time => property(&event, "timeStamp"),
        Read::Submitter => property(&property(&event, "submitter"), "value"),
        Read::Control(name) => property(
            &property(
                &property(&property(&event, "currentTarget"), "elements"),
                name,
            ),
            "value",
        ),
        Read::Detail(steps) => steps
            .iter()
            .fold(property(&event, "detail"), |at, step| property(&at, step)),
    };
    if value.is_undefined() || value.is_null() {
        Datum::Absent
    } else if let Some(on) = value.as_bool() {
        Datum::Boolean(on)
    } else if let Some(number) = value.as_f64() {
        Datum::Number(number)
    } else if let Some(text) = value.as_string() {
        Datum::Text(text)
    } else {
        Datum::Unreadable
    }
}

/// What a person was doing in a node about to be moved: the focused
/// element inside it, a text field's selection, how far a text area is
/// scrolled, and the page's selection in a `contenteditable`.
struct Doing {
    focused: HtmlElement,
    field: Option<(u32, u32, String)>,
    scrolled: Option<f64>,
    range: Option<Range>,
}

/// The page's selection by its two ends, the anchor first: kept as nodes
/// and offsets, so it keeps its direction.
#[derive(PartialEq)]
struct Range {
    anchor: (Node, u32),
    focus: (Node, u32),
}

/// What is focused inside `node`, if anything, with what a move costs it.
fn doing(document: &Document, node: &Node) -> Option<Doing> {
    let focused = document.active_element()?;
    if !node.contains(Some(&focused)) {
        return None;
    }
    let field = selection(&focused);
    let scrolled = focused
        .dyn_ref::<HtmlTextAreaElement>()
        .map(|area| area.scroll_top());
    let focused: HtmlElement = focused.dyn_into().ok()?;
    let range = match focused.is_content_editable() {
        true => range(document, node),
        false => None,
    };
    Some(Doing {
        focused,
        field,
        scrolled,
        range,
    })
}

/// The page's selection, where both its ends are inside `node`.
fn range(document: &Document, node: &Node) -> Option<Range> {
    let selection = document.get_selection().ok().flatten()?;
    let anchor = selection.anchor_node()?;
    let focus = selection.focus_node()?;
    if !node.contains(Some(&anchor)) || !node.contains(Some(&focus)) {
        return None;
    }
    Some(Range {
        anchor: (anchor, selection.anchor_offset()),
        focus: (focus, selection.focus_offset()),
    })
}

/// The selection of a text field, its start, end and direction; none of
/// an element that is no text field, or an input of a kind with none.
fn selection(focused: &Element) -> Option<(u32, u32, String)> {
    if let Some(input) = focused.dyn_ref::<HtmlInputElement>() {
        // An input of a kind with no selection answers none.
        match (
            input.selection_start(),
            input.selection_end(),
            input.selection_direction(),
        ) {
            (Ok(Some(start)), Ok(Some(end)), Ok(direction)) => {
                Some((start, end, direction.unwrap_or_default()))
            }
            _ => None,
        }
    } else if let Some(area) = focused.dyn_ref::<HtmlTextAreaElement>() {
        match (
            area.selection_start(),
            area.selection_end(),
            area.selection_direction(),
        ) {
            (Ok(Some(start)), Ok(Some(end)), Ok(direction)) => {
                Some((start, end, direction.unwrap_or_default()))
            }
            _ => None,
        }
    } else {
        None
    }
}

/// Give back what moving `node` cost and nothing else. A page whose
/// `moveBefore` kept it all sees nothing set.
fn keep(document: &Document, node: &Node, doing: Doing) -> Result<(), HtmlError> {
    let focused = document
        .active_element()
        .is_some_and(|active| active.is_same_node(Some(&doing.focused)));
    let scrolled = doing
        .focused
        .dyn_ref::<HtmlTextAreaElement>()
        .map(|area| area.scroll_top());
    let range = match doing.range {
        Some(_) => range(document, node),
        None => None,
    };
    if focused
        && selection(&doing.focused) == doing.field
        && scrolled == doing.scrolled
        && range == doing.range
    {
        return Ok(());
    }
    restore(document, node, doing)
}

/// Give back what taking `node` out cost: the focus, then the selection,
/// then the scroll, since setting a selection may scroll a text area.
fn restore(document: &Document, node: &Node, doing: Doing) -> Result<(), HtmlError> {
    doing.focused.focus().map_err(dom)?;
    if let Some((start, end, direction)) = doing.field {
        if let Some(input) = doing.focused.dyn_ref::<HtmlInputElement>() {
            input
                .set_selection_range_with_direction(start, end, &direction)
                .map_err(dom)?;
        } else if let Some(area) = doing.focused.dyn_ref::<HtmlTextAreaElement>() {
            area.set_selection_range_with_direction(start, end, &direction)
                .map_err(dom)?;
        }
    }
    // Only where both ends are still in the node moved: a selection whose
    // text a draw took out is not put back somewhere else.
    if let Some(Range { anchor, focus }) = doing.range
        && node.contains(Some(&anchor.0))
        && node.contains(Some(&focus.0))
        && let Some(selection) = document.get_selection().map_err(dom)?
    {
        selection
            .set_base_and_extent(&anchor.0, anchor.1, &focus.0, focus.1)
            .map_err(dom)?;
    }
    if let (Some(top), Some(area)) = (
        doing.scrolled,
        doing.focused.dyn_ref::<HtmlTextAreaElement>(),
    ) {
        area.set_scroll_top(top);
    }
    Ok(())
}

fn dom(error: JsValue) -> HtmlError {
    HtmlError::Dom(error.as_string().unwrap_or_else(|| format!("{error:?}")))
}

impl BrowserHost {
    /// What a person sees of a form control follows the view, as its
    /// attribute does, but for the control they are in. Once someone has
    /// typed into an input, its `value` attribute no longer drives what
    /// it shows; once they have ticked it, nor `checked` whether it is
    /// ticked; once they have chosen in a select, nor an option's
    /// `selected` whether it is chosen: the property does. So the view's
    /// `value` sets the property of an input or a text area too, its
    /// `checked` an input's, there or not, and its `selected` an option's,
    /// unless the control has the focus: what someone is typing or
    /// ticking now is theirs until they leave it, and the attribute keeps
    /// the view's value meanwhile. `disabled` needs no property: its
    /// attribute is what the page reads.
    fn live(&self, element: &Element, attributes: &[(String, Option<String>)]) {
        // The control focused, or the select its option is in. With
        // nothing focused, the page's body is, which holds every node.
        let focused = self.document.active_element().is_some_and(|active| {
            active.is_same_node(Some(element))
                || (active.local_name() == "select" && active.contains(Some(element)))
        });
        if focused {
            return;
        }
        let given = |name: &str| {
            attributes
                .iter()
                .find(|(held, _)| held == name)
                .map(|(_, value)| value.as_deref())
        };
        if let Some(input) = element.dyn_ref::<HtmlInputElement>() {
            if let Some(Some(value)) = given("value")
                && input.value() != value
            {
                input.set_value(value);
            }
            if let Some(checked) = given("checked") {
                input.set_checked(checked.is_some());
            }
        } else if let Some(area) = element.dyn_ref::<HtmlTextAreaElement>() {
            if let Some(Some(value)) = given("value")
                && area.value() != value
            {
                area.set_value(value);
            }
        } else if let Some(option) = element.dyn_ref::<HtmlOptionElement>()
            && let Some(selected) = given("selected")
        {
            option.set_selected(selected.is_some());
        }
    }
}

impl BrowserHost {
    /// Refuse an edit of a node the mount holds that is no longer under
    /// its root, nor one being built: the page took it out, as an element
    /// that replaces what it holds does. An edit of it would go to a node
    /// no one sees, so it is said, never repaired.
    fn held(&self, node: &Node) -> Result<(), HtmlError> {
        if self.root.contains(Some(node))
            || self.fresh.iter().any(|made| made.is_same_node(Some(node)))
        {
            return Ok(());
        }
        Err(HtmlError::Detached)
    }
}

impl HtmlHost for BrowserHost {
    type Node = Node;

    fn create(&mut self, value: HtmlNode) -> Result<Node, HtmlError> {
        let node = match &value {
            HtmlNode::Text(text) => Node::from(self.document.create_text_node(text)),
            HtmlNode::Element { tag, .. } => {
                Node::from(self.document.create_element(tag).map_err(dom)?)
            }
        };
        self.fresh.push(node.clone());
        if let HtmlNode::Element { .. } = value {
            self.set(&node, value)?;
        }
        Ok(node)
    }

    fn set(&mut self, node: &Node, value: HtmlNode) -> Result<(), HtmlError> {
        self.held(node)?;
        match value {
            HtmlNode::Text(text) if node.node_type() == Node::TEXT_NODE => {
                node.set_node_value(Some(&text));
                Ok(())
            }
            HtmlNode::Text(_) => Err(HtmlError::Host("make an element text".into())),
            HtmlNode::Element {
                tag,
                attributes,
                events,
            } => {
                let element = node
                    .dyn_ref::<Element>()
                    .ok_or_else(|| HtmlError::Host("set an element's content on text".into()))?;
                if !element.local_name().eq_ignore_ascii_case(&tag) {
                    return Err(HtmlError::Host("change an element's tag".into()));
                }
                // Only what the view writes is set, or removed where its
                // value says it is not there. An attribute the element or
                // the page set on itself is theirs, and stays: the view's
                // attributes are the template's, the same names at every
                // Set, and no other name is touched.
                for (key, value) in &attributes {
                    match value {
                        Some(value) => {
                            if element.get_attribute(key).as_deref() != Some(value.as_str()) {
                                element.set_attribute(key, value).map_err(dom)?;
                            }
                        }
                        None => {
                            if element.has_attribute(key) {
                                element.remove_attribute(key).map_err(dom)?;
                            }
                        }
                    }
                }
                self.live(element, &attributes);
                self.listen(element, events)
            }
        }
    }

    fn place(
        &mut self,
        node: &Node,
        parent: Option<&Node>,
        before: Option<&Node>,
    ) -> Result<(), HtmlError> {
        self.held(node)?;
        if let Some(parent) = parent {
            self.held(parent)?;
        }
        self.place_in(node, parent.unwrap_or(self.root.as_ref()), before)?;
        // A row is built under its own node, which is placed under the
        // root last: once a node is under the root, no row is being
        // built, and a node made and not under it is one a failed draw
        // left. None is held.
        if self.root.contains(Some(node)) {
            self.fresh.clear();
        }
        Ok(())
    }

    fn remove(&mut self, node: &Node) -> Result<(), HtmlError> {
        self.held(node)?;
        node.parent_node()
            .ok_or_else(|| HtmlError::Host("remove a node with no parent".into()))?
            .remove_child(node)
            .map(|_| ())
            .map_err(dom)
    }
}

impl BrowserHost {
    /// Put `node` under `parent` before `before`, moving it in place where
    /// the page can.
    fn place_in(&self, node: &Node, parent: &Node, before: Option<&Node>) -> Result<(), HtmlError> {
        let moving = node.parent_node().is_some();
        if moving && self.move_in_place && node.is_connected() == parent.is_connected() {
            let method =
                js_sys::Reflect::get(parent, &JsValue::from_str("moveBefore")).map_err(dom)?;
            if let Some(method) = method.dyn_ref::<js_sys::Function>() {
                // `moveBefore` is to keep the node's state, but not every
                // page keeps all of it: Chromium 144 keeps a text field's
                // value and loses its selection. What it lost is given
                // back.
                let doing = doing(&self.document, node);
                let before = before.map_or(JsValue::NULL, |node| JsValue::from(node.clone()));
                method.call2(parent, node, &before).map_err(dom)?;
                return match doing {
                    Some(doing) => keep(&self.document, node, doing),
                    None => Ok(()),
                };
            }
        }
        // Taken out and put back: the node and what it holds stay, and a
        // field's value with them, but the page blurs what was focused in
        // it. That focus and a text field's selection are given back.
        let doing = match moving {
            true => doing(&self.document, node),
            false => None,
        };
        parent.insert_before(node, before).map_err(dom)?;
        match doing {
            Some(doing) => restore(&self.document, node, doing),
            None => Ok(()),
        }
    }
}
