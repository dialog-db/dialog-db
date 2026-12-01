//! A mount adapter for HTML over generic tree edits: what a DOM applier
//! starts from (`design/views/plan.md`, step 7).

use dialog_corpus::Value;

use super::{Given, Posted};
use crate::edits::{EditedTree, TreeEdit};
use crate::{Error, data};

pub mod policy;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod browser;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use browser::BrowserHost;

/// The local payload of an HTML node. Children are edited separately.
#[derive(Clone, Debug, PartialEq)]
pub enum HtmlNode {
    /// A text node.
    Text(String),
    /// An element with its attributes and command listeners.
    Element {
        /// HTML tag name.
        tag: String,
        /// HTML attributes.
        attributes: Vec<(String, String)>,
        /// Notation command bindings on the element.
        events: Vec<Posted>,
    },
}

fn invalid() -> Error {
    Error::Refused("invalid HTML edit payload".into())
}

fn list(value: Value) -> Result<Vec<Value>, Error> {
    data::items(&value)?.ok_or_else(invalid)
}

fn text(value: Value) -> Result<String, Error> {
    String::try_from(value).map_err(|_| invalid())
}

fn array<const N: usize>(value: Value) -> Result<[Value; N], Error> {
    list(value)?.try_into().map_err(|_| invalid())
}

impl HtmlNode {
    /// The local payload an edit carries for this node.
    pub fn encode(&self) -> Result<Value, Error> {
        match self {
            Self::Text(text) => Ok(data::text(text)),
            Self::Element {
                tag,
                attributes,
                events,
            } => {
                let attributes = data::list(
                    attributes
                        .iter()
                        .map(|(key, value)| data::list([data::text(key), data::text(value)]))
                        .collect::<Result<Vec<_>, _>>()?,
                )?;
                let events = data::list(
                    events
                        .iter()
                        .map(|event| {
                            let fields = data::list(
                                event
                                    .fields
                                    .iter()
                                    .map(|(key, given)| {
                                        let (kind, value) = match given {
                                            Given::Value(value) => ("value", value.clone()),
                                            Given::Written(text) => ("written", data::text(text)),
                                            Given::Path(path) => {
                                                ("path", data::list(path.iter().map(data::text))?)
                                            }
                                        };
                                        data::list([data::text(key), data::text(kind), value])
                                    })
                                    .collect::<Result<Vec<_>, Error>>()?,
                            )?;
                            data::list([
                                data::text(&event.kind),
                                data::text(&event.command),
                                fields,
                            ])
                        })
                        .collect::<Result<Vec<_>, Error>>()?,
                )?;
                data::list([data::text(tag), attributes, events])
            }
        }
    }

    /// Decode the local payload sent by a watched HTML view.
    pub fn decode(value: Value) -> Result<Self, Error> {
        if let Value::String(text) = value {
            return Ok(Self::Text(text));
        }
        let [tag, attributes, events] = array(value)?;
        let attributes = list(attributes)?
            .into_iter()
            .map(|pair| {
                let [key, value] = array(pair)?;
                Ok((text(key)?, text(value)?))
            })
            .collect::<Result<_, Error>>()?;
        let events = list(events)?
            .into_iter()
            .map(|event| {
                let [kind, command, fields] = array(event)?;
                let fields = list(fields)?
                    .into_iter()
                    .map(|field| {
                        let [key, kind, value] = array(field)?;
                        let given = match text(kind)?.as_str() {
                            "value" => Given::Value(value),
                            "written" => Given::Written(text(value)?),
                            "path" => Given::Path(
                                list(value)?
                                    .into_iter()
                                    .map(text)
                                    .collect::<Result<_, _>>()?,
                            ),
                            _ => return Err(invalid()),
                        };
                        Ok((text(key)?, given))
                    })
                    .collect::<Result<_, Error>>()?;
                Ok(Posted {
                    kind: text(kind)?,
                    command: text(command)?,
                    fields,
                })
            })
            .collect::<Result<_, Error>>()?;
        Ok(Self::Element {
            tag: text(tag)?,
            attributes,
            events,
        })
    }
}

/// The operations a mounted HTML receiver requires from its host.
/// Implementations apply content as text and attributes, never markup.
pub trait HtmlHost {
    /// A handle to the existing mounted object.
    type Node: Clone;
    /// Create a detached node.
    fn create(&mut self, value: HtmlNode) -> Result<Self::Node, String>;
    /// Change local content without replacing the node or its children.
    fn set(&mut self, node: &Self::Node, value: HtmlNode) -> Result<(), String>;
    /// Insert or move a handle. A missing parent denotes the mount root.
    fn place(
        &mut self,
        node: &Self::Node,
        parent: Option<&Self::Node>,
        before: Option<&Self::Node>,
    ) -> Result<(), String>;
    /// Detach an entire subtree.
    fn remove(&mut self, node: &Self::Node) -> Result<(), String>;
}

/// Applies edits directly to a mounted HTML host. On an application
/// error discard the mount and seed a new one.
pub struct HtmlMount<H: HtmlHost> {
    host: H,
    mounted: EditedTree<H::Node>,
}

impl<H: HtmlHost> HtmlMount<H> {
    /// Start with an empty root.
    pub fn new(host: H) -> Self {
        Self {
            host,
            mounted: EditedTree::default(),
        }
    }

    /// The host after the applied edits.
    pub fn host(&self) -> &H {
        &self.host
    }

    fn node(&self, id: &str) -> Result<H::Node, String> {
        self.mounted
            .value(id)
            .cloned()
            .ok_or_else(|| format!("missing HTML node {id}"))
    }

    /// Apply one ordered batch from a trusted notation producer. A move
    /// keeps the mounted node and what it holds.
    pub fn apply(&mut self, edits: Vec<TreeEdit<Value>>) -> Result<(), String> {
        for edit in edits {
            let (node, at) = match edit {
                TreeEdit::Insert { id, at, value } => {
                    let node = self
                        .host
                        .create(HtmlNode::decode(value).map_err(|error| error.to_string())?)?;
                    self.mounted
                        .apply(TreeEdit::Insert {
                            id,
                            at: at.clone(),
                            value: node.clone(),
                        })
                        .map_err(|error| error.to_string())?;
                    (node, at)
                }
                TreeEdit::Move { id, to } => {
                    let node = self.node(&id)?;
                    self.mounted
                        .apply(TreeEdit::Move { id, to: to.clone() })
                        .map_err(|error| error.to_string())?;
                    (node, to)
                }
                TreeEdit::Remove { id } => {
                    let node = self.node(&id)?;
                    self.mounted
                        .apply(TreeEdit::Remove { id })
                        .map_err(|error| error.to_string())?;
                    self.host.remove(&node)?;
                    continue;
                }
                TreeEdit::Set { id, value } => {
                    let node = self.node(&id)?;
                    self.host.set(
                        &node,
                        HtmlNode::decode(value).map_err(|error| error.to_string())?,
                    )?;
                    continue;
                }
            };
            let parent = at.parent.as_deref().map(|id| self.node(id)).transpose()?;
            let before = at.before.as_deref().map(|id| self.node(id)).transpose()?;
            self.host.place(&node, parent.as_ref(), before.as_ref())?;
        }
        Ok(())
    }
}
