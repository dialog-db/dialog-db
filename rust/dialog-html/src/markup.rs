//! Markup built as one value, as a page or a view in the notation's
//! agreed spelling builds it (`design/relations/haiku/guide.md`,
//! "Pages"), drawn on a host: `[:tag {attributes} children…]`.
//!
//! A handler in it, an event attribute holding the fact to assert when
//! the event fires (`:onchange` holding the record
//! `phase::handler` keeps a resolved write as), crosses to the page as
//! every event does: a [`Binding`], its kind and an id, and nothing of
//! the fact. The record stays here, under the id. When the page sends
//! back the [`Fired`] of that id, [`Markup::fired`] gives the fact, and
//! the embedder sends it with `dialog_notation::phase::handler::send`,
//! which refuses one whose entity its payload does not derive, a handler
//! changed after the rule built it, as `Error::Forged`.
//!
//! Every element and every other attribute is read under the `ui`
//! policy, [`Html`], as a template is where it is defined: markup built
//! from a row's values is checked where it is drawn.

use std::collections::BTreeMap;

use dialog_corpus::Value;
use dialog_notation::phase::Fact;
use dialog_notation::phase::handler;
use dialog_notation::view::Attribute;
use dialog_notation::view::policy::Policy;
use dialog_notation::{Error, Syntax};

use super::{Binding, Fired, Html, HtmlError, HtmlHost, HtmlNode, Refused, textual};

/// Markup values drawn on a host, and the handler of each event bound in
/// them, by the id the page is given for it.
#[derive(Debug)]
pub struct Markup<H: HtmlHost> {
    host: H,
    handlers: BTreeMap<u32, Fact>,
    next: u32,
}

impl<H: HtmlHost> Markup<H> {
    /// Nothing drawn on `host` yet.
    pub fn new(host: H) -> Self {
        Self {
            host,
            handlers: BTreeMap::new(),
            next: 0,
        }
    }

    /// The host.
    pub fn host(&self) -> &H {
        &self.host
    }

    /// The host, to take what it recorded.
    pub fn host_mut(&mut self) -> &mut H {
        &mut self.host
    }

    /// Draw `markup`, one element, under the mount root, last. An element
    /// or attribute the `ui` policy does not accept is refused, and so is
    /// a handler under an attribute that names no event, `on<kind>`.
    pub fn draw(&mut self, markup: &Syntax) -> Result<H::Node, HtmlError> {
        let node = self.element(markup)?;
        self.host.place(&node, None, None)?;
        Ok(node)
    }

    /// The fact the event of `fired` asserts: the handler held under its
    /// id. An id never issued is [`Refused::Unknown`], and a page that
    /// read anything off it, which a handler asks for nothing of, is
    /// [`Refused::Shape`].
    pub fn fired(&self, fired: &Fired) -> Result<Fact, Refused> {
        let handler = self
            .handlers
            .get(&fired.binding)
            .ok_or(Refused::Unknown(fired.binding))?;
        if !fired.data.is_empty() {
            return Err(Refused::Shape {
                binding: fired.binding,
                reads: 0,
                sent: fired.data.len(),
            });
        }
        Ok(handler.clone())
    }

    fn element(&mut self, markup: &Syntax) -> Result<H::Node, HtmlError> {
        let refused = |why: String| HtmlError::Host(format!("{markup}: {why}"));
        let Syntax::Tuple(items) = markup else {
            return Err(refused(
                "an element is `[:tag {attributes} children…]`".into(),
            ));
        };
        let Some(tag) = items.first().and_then(Syntax::as_label) else {
            return Err(refused("an element starts with its tag, `:li`".into()));
        };
        Html.element(tag, markup).map_err(policy)?;
        let (written, children) = match items.get(1) {
            Some(Syntax::Map(entries)) => (entries.as_slice(), &items[2..]),
            _ => (&[][..], &items[1..]),
        };
        let mut attributes = Vec::new();
        let mut events = Vec::new();
        for (key, value) in written {
            let name = match key {
                Syntax::Reference(name) => name.as_str(),
                other => other
                    .as_label()
                    .ok_or_else(|| refused(format!("{other} names no attribute")))?,
            };
            if let Some(fact) = handler::fact(value) {
                let Some(kind) = name.strip_prefix("on").filter(|kind| !kind.is_empty()) else {
                    return Err(refused(format!(
                        "`:{name}` holds a handler, and a handler stands under the event it \
                         answers, `:onclick`"
                    )));
                };
                let id = self.next;
                self.next += 1;
                self.handlers.insert(id, fact);
                events.push(Binding {
                    kind: kind.to_string(),
                    binding: id,
                    reads: Vec::new(),
                    posts: true,
                    prevent_default: false,
                    stop_propagation: false,
                });
                continue;
            }
            let (checked, shown) = match value {
                Syntax::Constant(Value::Boolean(on)) if textual(name) => {
                    (Attribute::Text(on.to_string()), Some(on.to_string()))
                }
                Syntax::Constant(Value::Boolean(true)) => (Attribute::Present, Some(String::new())),
                Syntax::Constant(Value::Boolean(false)) => (Attribute::Present, None),
                Syntax::Constant(Value::String(text)) => {
                    (Attribute::Text(text.clone()), Some(text.clone()))
                }
                Syntax::Constant(value) => (
                    Attribute::Value(Syntax::Constant(value.clone())),
                    Some(dialog_notation::view::text(value)),
                ),
                other => {
                    return Err(refused(format!(
                        "`:{name}` holds {other}, and an attribute holds a value"
                    )));
                }
            };
            Html.attribute(tag, name, &checked).map_err(policy)?;
            attributes.push((name.to_string(), shown));
        }
        let node = self.host.create(HtmlNode::Element {
            tag: tag.to_string(),
            attributes,
            events,
        })?;
        self.children(&node, children, markup)?;
        Ok(node)
    }

    /// Draw `children` under `node`, in order. A list of elements, which
    /// is what a deduction listing a view's rows derives (`[[:li …]
    /// [:li …]]`, a list whose first item is no tag), stands for its
    /// items, each drawn where the list stands; an empty list draws
    /// nothing.
    fn children(
        &mut self,
        node: &H::Node,
        children: &[Syntax],
        markup: &Syntax,
    ) -> Result<(), HtmlError> {
        for child in children {
            let drawn = match child {
                Syntax::Tuple(items) if items.first().and_then(Syntax::as_label).is_none() => {
                    self.children(node, items, markup)?;
                    continue;
                }
                Syntax::Tuple(_) => self.element(child)?,
                Syntax::Constant(value) => self
                    .host
                    .create(HtmlNode::Text(dialog_notation::view::text(value)))?,
                other => {
                    return Err(HtmlError::Host(format!(
                        "{markup}: {other} is no element and no value, which is what an \
                         element holds"
                    )));
                }
            };
            self.host.place(&drawn, Some(node), None)?;
        }
        Ok(())
    }
}

/// A refusal of the `ui` policy, as a host's.
fn policy(error: Error) -> HtmlError {
    HtmlError::Host(error.to_string())
}
