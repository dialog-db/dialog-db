use wasm_bindgen::{JsCast as _, JsValue};
use web_sys::{Document, Element, HtmlElement, HtmlInputElement, HtmlTextAreaElement, Node};

use super::{HtmlHost, HtmlNode, Posted};

/// Mounts trusted notation view edits into a real browser element.
/// The supplied callback reconciles notation event bindings with the
/// application's command dispatcher.
///
/// A move places the node the page holds. Where the page has
/// `moveBefore`, the node is moved without leaving the document, and
/// keeps all its state. Without it, the node is taken out and put back:
/// - It stays the same node, with what it holds, and a field's value
///   with it.
/// - The focus inside it and a text field's selection are given back.
/// - Other state is not, since the page's removal steps end it. That
///   includes:
///   - an IME composition in progress;
///   - a playing `<audio>` or `<video>`, which pauses;
///   - an `<iframe>`, whose document is loaded again;
///   - a popover or a modal `<dialog>` shown, which closes;
///   - fullscreen on the node;
///   - pointer capture;
///   - CSS animations and transitions, which start again;
///   - the scroll position of what scrolls inside the node;
///   - a selection in a `contenteditable`, which is a range, not a
///     field's.
///
///   Only the focus and a field's selection are tested
///   (`tests/browser.rs`).
pub struct BrowserHost<F> {
    root: Element,
    document: Document,
    events: F,
    /// Whether a move uses `moveBefore` where the page has it.
    move_in_place: bool,
}

impl<F> BrowserHost<F> {
    /// Use an empty element as the mount point.
    pub fn new(root: Element, events: F) -> Result<Self, String> {
        if root.has_child_nodes() {
            return Err("the HTML mount root must be empty".into());
        }
        let document = root
            .owner_document()
            .ok_or("the mount root has no document")?;
        Ok(Self {
            root,
            document,
            events,
            move_in_place: true,
        })
    }

    /// This host, moving a node by taking it out and putting it back
    /// even where the page has `moveBefore`: the path of a page without
    /// it, which a test takes on any page.
    pub fn without_move_before(mut self) -> Self {
        self.move_in_place = false;
        self
    }
}

/// What a person was doing in a node about to be taken out and put back:
/// the focused element inside it, and the selection of a text field.
struct Doing {
    focused: HtmlElement,
    selection: Option<(u32, u32, String)>,
}

/// What is focused inside `node`, if anything, with its selection.
fn doing(document: &Document, node: &Node) -> Option<Doing> {
    let focused = document.active_element()?;
    if !node.contains(Some(&focused)) {
        return None;
    }
    let selection = if let Some(input) = focused.dyn_ref::<HtmlInputElement>() {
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
    };
    Some(Doing {
        focused: focused.dyn_into().ok()?,
        selection,
    })
}

/// Give back what taking a node out cost: its focus, and the selection
/// of its text field.
fn restore(doing: Doing) -> Result<(), String> {
    doing.focused.focus().map_err(dom)?;
    if let Some((start, end, direction)) = doing.selection {
        if let Some(input) = doing.focused.dyn_ref::<HtmlInputElement>() {
            input
                .set_selection_range_with_direction(start, end, &direction)
                .map_err(dom)?;
        } else if let Some(area) = doing.focused.dyn_ref::<HtmlTextAreaElement>() {
            area.set_selection_range_with_direction(start, end, &direction)
                .map_err(dom)?;
        }
    }
    Ok(())
}

fn dom(error: JsValue) -> String {
    error.as_string().unwrap_or_else(|| format!("{error:?}"))
}

impl<F: FnMut(&Element, Vec<Posted>) -> Result<(), String>> HtmlHost for BrowserHost<F> {
    type Node = Node;

    fn create(&mut self, value: HtmlNode) -> Result<Node, String> {
        let node = match &value {
            HtmlNode::Text(text) => return Ok(self.document.create_text_node(text).into()),
            HtmlNode::Element { tag, .. } => {
                Node::from(self.document.create_element(tag).map_err(dom)?)
            }
        };
        self.set(&node, value)?;
        Ok(node)
    }

    fn set(&mut self, node: &Node, value: HtmlNode) -> Result<(), String> {
        match value {
            HtmlNode::Text(text) if node.node_type() == Node::TEXT_NODE => {
                node.set_node_value(Some(&text));
                Ok(())
            }
            HtmlNode::Text(_) => Err("an HTML element cannot become text".into()),
            HtmlNode::Element {
                tag,
                attributes,
                events,
            } => {
                let element = node
                    .dyn_ref::<Element>()
                    .ok_or("expected an HTML element")?;
                if !element.local_name().eq_ignore_ascii_case(&tag) {
                    return Err("an HTML edit cannot change an element's tag".into());
                }
                for key in element
                    .get_attribute_names()
                    .iter()
                    .filter_map(|key| key.as_string())
                {
                    if !attributes.iter().any(|(name, _)| name == &key) {
                        element.remove_attribute(&key).map_err(dom)?;
                    }
                }
                for (key, value) in attributes {
                    if element.get_attribute(&key).as_deref() != Some(&value) {
                        element.set_attribute(&key, &value).map_err(dom)?;
                    }
                }
                (self.events)(element, events)
            }
        }
    }

    fn place(
        &mut self,
        node: &Node,
        parent: Option<&Node>,
        before: Option<&Node>,
    ) -> Result<(), String> {
        let parent = parent.unwrap_or(self.root.as_ref());
        let moving = node.parent_node().is_some();
        if moving && self.move_in_place && node.is_connected() == parent.is_connected() {
            let method =
                js_sys::Reflect::get(parent, &JsValue::from_str("moveBefore")).map_err(dom)?;
            if let Some(method) = method.dyn_ref::<js_sys::Function>() {
                let before = before.map_or(JsValue::NULL, |node| JsValue::from(node.clone()));
                method.call2(parent, node, &before).map_err(dom)?;
                return Ok(());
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
            Some(doing) => restore(doing),
            None => Ok(()),
        }
    }

    fn remove(&mut self, node: &Node) -> Result<(), String> {
        node.parent_node()
            .ok_or("the removed HTML node has no parent")?
            .remove_child(node)
            .map(|_| ())
            .map_err(dom)
    }
}
