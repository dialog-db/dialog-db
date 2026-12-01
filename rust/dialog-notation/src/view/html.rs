//! The HTML applier: a mount's edits applied to an HTML host, each row
//! drawn from its repeat's markup (`design/views/plan.md`, step 7).

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;

use super::mount::{Edit, Holes, Path, Step};
use super::places::{Lands, Places, Repeat};
use super::tree::text as shown_as;
use super::{Attribute, Element, Given, Input, Node, Piece, Posted};
use crate::{Error, data};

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

/// One row a mount holds: its holes, and the host's nodes for its
/// markup.
struct Row<N> {
    holes: Holes,
    /// Each element of the row's markup that it draws itself, by its
    /// path from the row's element; the row's element at `[]`.
    elements: BTreeMap<Vec<usize>, N>,
    /// Each child that is text, by its element's path and its index.
    texts: BTreeMap<(Vec<usize>, usize), N>,
}

/// Applies a mount's edits to an HTML host: each row is drawn from its
/// repeat's markup in [`Places`], its holes filled, and placed where its
/// repeat stands in the row above it, in key order. A move places the
/// node the host already holds, with everything under it. On an error,
/// discard the mount and start again from a snapshot.
pub struct HtmlMount<H: HtmlHost> {
    host: H,
    places: Places,
    rows: BTreeMap<Path, Row<H::Node>>,
}

/// Where a row's node goes: the node it stands under, `None` for the
/// mount root, and the node it stands before, `None` to stand last.
type Position<N> = (Option<N>, Option<N>);

fn missing(path: &[Step]) -> String {
    format!("no HTML row is held at {path:?}")
}

/// The element at a path under an element.
fn element_at<'a>(element: &'a Element, path: &[usize]) -> Option<&'a Element> {
    match path.split_first() {
        None => Some(element),
        Some((index, rest)) => match element.children.get(*index)? {
            Node::Element(child) => element_at(child, rest),
            _ => None,
        },
    }
}

/// A hole's value as text, empty where the row binds none.
fn shown(holes: &Holes, field: &str) -> String {
    holes
        .get(field)
        .cloned()
        .flatten()
        .map(|value| shown_as(&value))
        .unwrap_or_default()
}

/// An element's own content, its holes filled.
fn local(element: &Element, holes: &Holes) -> HtmlNode {
    let pieces = |pieces: &[Piece]| {
        pieces
            .iter()
            .map(|piece| match piece {
                Piece::Text(text) => text.clone(),
                Piece::Value(value) => value.to_string(),
                Piece::Variable(field) => shown(holes, field),
            })
            .collect::<String>()
    };
    HtmlNode::Element {
        tag: element.tag.clone(),
        attributes: element
            .attributes
            .iter()
            .map(|(name, attribute)| {
                let value = match attribute {
                    Attribute::Text(text) => text.clone(),
                    Attribute::Value(value) => value.to_string(),
                    Attribute::Variable(field) => shown(holes, field),
                    Attribute::Parts(parts) => pieces(parts),
                    Attribute::Present => String::new(),
                };
                (name.clone(), value)
            })
            .collect(),
        events: element
            .events
            .iter()
            .map(|event| Posted {
                kind: event.kind.clone(),
                command: event.command.clone(),
                fields: event
                    .fields
                    .iter()
                    .map(|(label, input)| {
                        let given = match input {
                            Input::Variable(field) => match holes.get(field).cloned().flatten() {
                                Some(value) => Given::Value(value),
                                None => Given::Written(String::new()),
                            },
                            Input::Value(value) => Given::Written(value.to_string()),
                            Input::Path(steps) => Given::Path(steps.clone()),
                        };
                        (label.clone(), given)
                    })
                    .collect(),
            })
            .collect(),
    }
}

impl<H: HtmlHost> HtmlMount<H> {
    /// An empty mount of a view whose chains stand as `places` says: the
    /// mount the edits come from was made with `places.chains()`.
    pub fn new(host: H, places: Places) -> Self {
        Self {
            host,
            places,
            rows: BTreeMap::new(),
        }
    }

    /// The host after the applied edits.
    pub fn host(&self) -> &H {
        &self.host
    }

    /// The repeat a row at `path` is of.
    fn repeat(&self, path: &[Step]) -> Result<&Repeat, String> {
        let step = path.last().ok_or_else(|| missing(path))?;
        let chain = self
            .places
            .chains()
            .get(step.chain)
            .ok_or_else(|| format!("no chain {} in this view", step.chain))?;
        self.places
            .get(&chain.id, path.len() - 1)
            .ok_or_else(|| format!("no repeat of {} at level {}", chain.id, path.len() - 1))
    }

    /// The node a row at `path` stands under, and the node it stands
    /// before: after the rows of its repeat with lesser keys, before the
    /// next of them, or else before what follows its slot.
    fn position(&self, path: &[Step]) -> Result<Position<H::Node>, String> {
        let repeat = self.repeat(path)?;
        let (step, parent_path) = path.split_last().ok_or_else(|| missing(path))?;
        let siblings = self
            .rows
            .range(path.to_vec()..)
            .skip_while(|(held, _)| held.as_slice() == path)
            .take_while(|(held, _)| held.starts_with(parent_path))
            .find(|(held, _)| {
                held.len() == path.len() && held.last().is_some_and(|last| last.chain == step.chain)
            })
            .and_then(|(_, row)| row.elements.get(&Vec::new()).cloned());
        if parent_path.is_empty() {
            return Ok((None, siblings));
        }
        let parent = self
            .rows
            .get(parent_path)
            .ok_or_else(|| missing(parent_path))?;
        let element = parent.elements.get(&repeat.at).cloned().ok_or_else(|| {
            format!(
                "the row at {parent_path:?} holds no element at {:?}",
                repeat.at
            )
        })?;
        if siblings.is_some() {
            return Ok((Some(element), siblings));
        }
        // What follows the slot: a child drawn by the row above, or the
        // first row of a repeat standing at a later slot.
        let above = self.repeat(parent_path)?;
        let count = element_at(&above.markup, &repeat.at).map_or(0, |at| at.children.len());
        for slot in repeat.slot + 1..count {
            let mut child = repeat.at.clone();
            child.push(slot);
            if let Some(node) = parent
                .elements
                .get(&child)
                .or_else(|| parent.texts.get(&(repeat.at.clone(), slot)))
            {
                return Ok((Some(element), Some(node.clone())));
            }
            let first = self
                .rows
                .range(parent_path.to_vec()..)
                .take_while(|(held, _)| held.starts_with(parent_path))
                .find(|(held, _)| {
                    held.len() == path.len()
                        && held.last().is_some_and(|last| {
                            self.repeat(held)
                                .is_ok_and(|other| other.at == repeat.at && other.slot == slot)
                                && last.chain != step.chain
                        })
                })
                .and_then(|(_, row)| row.elements.get(&Vec::new()).cloned());
            if first.is_some() {
                return Ok((Some(element), first));
            }
        }
        Ok((Some(element), None))
    }

    /// Draw the row's markup at `path` under `parent`, but for the
    /// children where a repeat below stands.
    fn draw(
        &mut self,
        element: &Element,
        at: Vec<usize>,
        cut: &[(Vec<usize>, usize)],
        row: &mut Row<H::Node>,
    ) -> Result<H::Node, String> {
        let node = self.host.create(local(element, &row.holes))?;
        for (index, child) in element.children.iter().enumerate() {
            if cut
                .iter()
                .any(|(parent, slot)| *parent == at && *slot == index)
            {
                continue;
            }
            let drawn = match child {
                Node::Element(child) => {
                    let mut below = at.clone();
                    below.push(index);
                    self.draw(child, below, cut, row)?
                }
                Node::Text(text) => {
                    let text = self.host.create(HtmlNode::Text(text.clone()))?;
                    row.texts.insert((at.clone(), index), text.clone());
                    text
                }
                Node::Value(value) => {
                    let text = self.host.create(HtmlNode::Text(value.to_string()))?;
                    row.texts.insert((at.clone(), index), text.clone());
                    text
                }
                Node::Variable(field) => {
                    let text = self.host.create(HtmlNode::Text(shown(&row.holes, field)))?;
                    row.texts.insert((at.clone(), index), text.clone());
                    text
                }
            };
            self.host.place(&drawn, Some(&node), None)?;
        }
        row.elements.insert(at, node.clone());
        Ok(node)
    }

    /// Apply a mount's edits, in order. An edit that names a row not
    /// held is refused; the edits before it stay applied.
    pub fn apply(&mut self, edits: &[Edit]) -> Result<(), String> {
        for edit in edits {
            match edit {
                Edit::Insert { path, holes, .. } => {
                    if self.rows.contains_key(path) {
                        return Err(format!("an HTML row is already held at {path:?}"));
                    }
                    let repeat = self.repeat(path)?.clone();
                    let cut: Vec<(Vec<usize>, usize)> = repeat
                        .nested
                        .iter()
                        .filter_map(|(chain, level)| self.places.get(chain, *level))
                        .map(|nested| (nested.at.clone(), nested.slot))
                        .collect();
                    let mut row = Row {
                        holes: holes.clone(),
                        elements: BTreeMap::new(),
                        texts: BTreeMap::new(),
                    };
                    let node = self.draw(&repeat.markup, Vec::new(), &cut, &mut row)?;
                    let (parent, before) = self.position(path)?;
                    self.host.place(&node, parent.as_ref(), before.as_ref())?;
                    self.rows.insert(path.clone(), row);
                }
                Edit::Set { path, holes } => {
                    let repeat = self.repeat(path)?.clone();
                    let row = self.rows.get_mut(path).ok_or_else(|| missing(path))?;
                    row.holes.extend(holes.clone());
                    let mut elements = BTreeSet::new();
                    for hole in repeat
                        .holes
                        .iter()
                        .filter(|hole| holes.contains_key(&hole.field))
                    {
                        match &hole.lands {
                            Lands::Text(index) => {
                                if let Some(node) = row.texts.get(&(hole.element.clone(), *index)) {
                                    self.host.set(
                                        node,
                                        HtmlNode::Text(shown(&row.holes, &hole.field)),
                                    )?;
                                }
                            }
                            _ => {
                                elements.insert(hole.element.clone());
                            }
                        }
                    }
                    for at in elements {
                        let (Some(node), Some(element)) =
                            (row.elements.get(&at), element_at(&repeat.markup, &at))
                        else {
                            continue;
                        };
                        self.host.set(node, local(element, &row.holes))?;
                    }
                }
                Edit::Move { from, to, .. } => {
                    let moved: Vec<Path> = self
                        .rows
                        .range(from.clone()..)
                        .take_while(|(held, _)| held.starts_with(from))
                        .map(|(held, _)| held.clone())
                        .collect();
                    if moved.is_empty() {
                        return Err(missing(from));
                    }
                    for held in moved {
                        if let Some(row) = self.rows.remove(&held) {
                            let mut now = to.clone();
                            now.extend_from_slice(&held[from.len()..]);
                            self.rows.insert(now, row);
                        }
                    }
                    let node = self
                        .rows
                        .get(to)
                        .and_then(|row| row.elements.get(&Vec::new()).cloned())
                        .ok_or_else(|| missing(to))?;
                    let (parent, before) = self.position(to)?;
                    self.host.place(&node, parent.as_ref(), before.as_ref())?;
                }
                Edit::Remove { path } => {
                    let node = self
                        .rows
                        .get(path)
                        .and_then(|row| row.elements.get(&Vec::new()).cloned())
                        .ok_or_else(|| missing(path))?;
                    self.host.remove(&node)?;
                    let gone: Vec<Path> = self
                        .rows
                        .range(path.clone()..)
                        .take_while(|(held, _)| held.starts_with(path))
                        .map(|(held, _)| held.clone())
                        .collect();
                    for held in gone {
                        self.rows.remove(&held);
                    }
                }
            }
        }
        Ok(())
    }
}
