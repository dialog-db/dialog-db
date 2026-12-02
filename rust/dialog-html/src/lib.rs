//! The HTML applier for Dialog-DB views: the notation's mount layer's
//! edits applied to an HTML host, each row drawn from its repeat's
//! markup (`design/views/plan.md`, step 7).
//!
//! It takes from `dialog-notation` only what a renderer takes: the
//! mount's [`Edit`]s, the view's [`Places`], and the checked template
//! tree, with its `markup` feature and no repository. Nothing in the
//! notation depends on it.
//!
//! It also holds the HTML renderer's policy, [`Html`]: which elements and
//! attributes a page accepts of a `ui` view. The notation reads a `ui`
//! view only under a policy, so an embedder that renders HTML gives its
//! analyzer this one:
//!
//! ```no_run
//! # fn main() -> Result<(), dialog_notation::Error> {
//! let analyzer = dialog_notation::Analyzer::new()?.with_policies(dialog_html::policies());
//! # let _ = analyzer;
//! # Ok(())
//! # }
//! ```
//!
//! Without it, a view whose head says `display: :ui`, or no display, is
//! refused where it is defined, as `Error::Unchecked("ui")`.
//!
//! # What the page must not load
//!
//! The policy assumes the page loads no library that reads attributes as
//! code. Refusing names is not a boundary against one: such a library
//! runs a value, or makes a request with the person's credentials, from
//! any attribute its convention names, and those conventions are open.
//!
//! What [`Html`] does with the names such libraries read:
//! - **Refused by its shape:**
//!   - a hyphenated name that is not `data-…`, `aria-…` or HTML's own:
//!     htmx's `hx-get`, `hx-post`, `hx-vals`, `hx-on`; Alpine's
//!     `x-data`, `x-init`, `x-bind`; Vue's `v-bind`; `ng-click`;
//!   - any name with `:`, `@` or an empty segment: `hx-on:click`,
//!     `@click`, `data-hx-on--click`.
//! - **Refused as a handler:** a name whose first segment starts `on`,
//!   or with a later segment `on` itself: `onclick`, Datastar's
//!   `data-on-click`, htmx's `data-hx-on`.
//! - **Taken:** every other `data-…` name, since views write data in
//!   them, and that includes names libraries read as code:
//!   - Datastar's `data-text`, `data-show`, `data-bind`, `data-signals`,
//!     `data-effect`, `data-computed`;
//!   - htmx's `data-hx-get`, `data-hx-vals`;
//!   - Alpine's `data-x-data`;
//!   - Knockout's `data-bind`.
//!
//!   A row's value written into one of them runs.
//!
//! So a page that mounts views loads none of these libraries. An
//! embedder whose page does gives its analyzer a policy for `ui` that
//! wraps [`Html`] and refuses that library's prefixes.

use std::collections::{BTreeMap, BTreeSet};

use dialog_corpus::Value;
use dialog_notation::view::mount::{Edit, Holes, Path, Step};
use dialog_notation::view::places::{Lands, Places, Repeat};
use dialog_notation::view::policy::UI;
use dialog_notation::view::text as shown_as;
use dialog_notation::view::{Attribute, Element, Given, Input, Node, Piece, Posted};

pub mod policy;
pub use policy::{Html, policies};

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod browser;
mod string;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use browser::BrowserHost;
pub use string::{StringHost, render};
#[cfg(feature = "wire")]
pub mod wire;

/// The local payload of an HTML node. Children are edited separately.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub enum HtmlNode {
    /// A text node.
    Text(String),
    /// An element with its attributes and command listeners.
    Element {
        /// HTML tag name.
        tag: String,
        /// HTML attributes, each by its name: its value, or `None` where
        /// the view says it is not there, a variable written whole being
        /// `false` or having no value.
        attributes: Vec<(String, Option<String>)>,
        /// Notation command bindings on the element.
        events: Vec<Posted>,
    },
}

/// Why an edit, or a host's operation, was not applied. On any, discard
/// the mount and start again from a snapshot.
#[derive(Debug, thiserror::Error)]
pub enum HtmlError {
    /// No row is held at the path an edit names.
    #[error("no HTML row is held at {0:?}")]
    Missing(Path),
    /// A row is already held at the path an edit inserts at.
    #[error("an HTML row is already held at {0:?}")]
    Duplicate(Path),
    /// An edit names a chain the view's places do not have.
    #[error("no chain {0} in this view")]
    UnknownChain(usize),
    /// A chain has no repeat at the level an edit names.
    #[error("no repeat of {chain} at level {level}")]
    NoRepeat {
        /// The chain.
        chain: String,
        /// The level.
        level: usize,
    },
    /// The row above holds no element where a repeat stands.
    #[error("the row at {row:?} holds no element at {at:?}")]
    NoElement {
        /// The row above.
        row: Path,
        /// Where the repeat stands in it.
        at: Vec<usize>,
    },
    /// A view read under another display's policy than `ui`'s.
    #[error(
        "a page draws a view read under the `ui` policy alone, and this one was read under \
         {0:?}"
    )]
    Unchecked(BTreeSet<String>),
    /// The page refused an operation: what it said.
    #[error("the page refused: {0}")]
    Dom(String),
    /// A host was asked what it cannot do: an element made text, a tag
    /// changed, a root that is not empty.
    #[error("the host cannot: {0}")]
    Host(String),
    /// A node the mount holds is no longer under its root: the page took
    /// it out, as an element that replaces what it holds does. Its edits
    /// would go to a node no one sees; discard the mount and start again
    /// from a snapshot, or leave the element's content to it.
    #[error(
        "a node the mount holds is no longer under its root: the page took it out, as an \
         element that replaces what it holds does"
    )]
    Detached,
    /// The frame did not apply to the mount.
    #[error(transparent)]
    Mount(#[from] dialog_notation::view::mount::MountError),
}

/// The operations a mounted HTML receiver requires from its host.
/// Implementations apply content as text and attributes, never markup.
pub trait HtmlHost {
    /// A handle to the existing mounted object.
    type Node: Clone;
    /// Create a detached node.
    fn create(&mut self, value: HtmlNode) -> Result<Self::Node, HtmlError>;
    /// Change local content without replacing the node or its children.
    /// `value` lists the same attribute names as the node's `create`, a
    /// template's names being fixed: set each that has a value, remove
    /// each that has none, and touch no other, since an attribute not
    /// listed was set by the element or the page and is theirs.
    fn set(&mut self, node: &Self::Node, value: HtmlNode) -> Result<(), HtmlError>;
    /// Insert or move a handle. A missing parent denotes the mount root.
    fn place(
        &mut self,
        node: &Self::Node,
        parent: Option<&Self::Node>,
        before: Option<&Self::Node>,
    ) -> Result<(), HtmlError>;
    /// Detach an entire subtree.
    fn remove(&mut self, node: &Self::Node) -> Result<(), HtmlError>;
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

fn missing(path: &[Step]) -> HtmlError {
    HtmlError::Missing(path.to_vec())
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

/// Whether an attribute reads a boolean as its text, `true` or `false`,
/// rather than by being there: ARIA's states and a page's data.
fn textual(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name.starts_with("aria-") || name.starts_with("data-")
}

/// `text` as one component of a URL: every byte but a letter, a digit
/// and `-._~` percent-encoded, so a value written after a URL's fixed
/// start stays inside the component it was written into. `/evil.org`
/// after `/` is a path, `%2Fevil.org`, and never another origin; a `?`
/// or `#` in it starts no query or fragment.
fn component(text: &str) -> String {
    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                encoded.push(char::from(byte));
            }
            other => encoded.push_str(&format!("%{other:02X}")),
        }
    }
    encoded
}

/// An element's own content, its holes filled. A value written into an
/// attribute that takes a URL is percent-encoded as one component of it
/// ([`component`]): the policy took the URL for its fixed start, and the
/// value must not move what that start settled.
///
/// An attribute a variable writes whole stands as its value says, as a
/// constant does (`:draft true`): `true` present with no value, `false`
/// or no value not there, since a page takes `checked="false"` as
/// checked. An attribute is boolean by the value it is given, not by its
/// name, but for an `aria-` or `data-` attribute, which reads the text:
/// `aria-pressed="false"` is a toggle that is off, and absent is no
/// toggle. A boolean is written into one as `true` or `false`, and only
/// no value leaves it out.
///
/// It follows tonk-display's rule in deciding by the value's type, not
/// by a name list, and differs from it where that rule loses the page's
/// state:
/// - tonk-display assigns a non-text value as a property alone, so
///   `checked={done}` never reflects to the attribute and the two drift
///   apart. Here a boolean is the attribute there or not, and the host
///   sets the live property of `checked` and `selected` as well, the only
///   ones whose attribute stops driving what the page shows.
/// - tonk-display assigns text as a property where the element has one,
///   so the text `false` reaching `hidden` turns it on. Here text is an
///   attribute, and only the `value` property is set from it: only a
///   boolean `false` takes an attribute off.
/// - Removing an attribute after a person ticked a box leaves it ticked
///   there; here the host sets the property too.
/// - A part with no value in an attribute written as parts is written
///   empty here; tonk-display leaves the attribute as it was until the
///   part comes.
fn local(element: &Element, holes: &Holes) -> HtmlNode {
    let pieces = |name: &str, pieces: &[Piece]| {
        let url = policy::takes_url(name);
        pieces
            .iter()
            .map(|piece| match piece {
                Piece::Text(text) => text.clone(),
                Piece::Value(value) => value.to_string(),
                Piece::Variable(field) if url => component(&shown(holes, field)),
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
                    Attribute::Text(text) => Some(text.clone()),
                    Attribute::Value(value) => Some(value.to_string()),
                    Attribute::Variable(field) => match holes.get(field).cloned().flatten() {
                        None => None,
                        // `aria-pressed="false"` is a toggle that is off:
                        // these read the text.
                        Some(Value::Boolean(on)) if textual(name) => Some(on.to_string()),
                        Some(Value::Boolean(false)) => None,
                        Some(Value::Boolean(true)) => Some(String::new()),
                        Some(value) => Some(shown_as(&value)),
                    },
                    Attribute::Parts(parts) => Some(pieces(name, parts)),
                    Attribute::Present => Some(String::new()),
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
                    .map(|(name, input)| {
                        let given = match input {
                            Input::Variable(field) => match holes.get(field).cloned().flatten() {
                                Some(value) => Given::Value(value),
                                None => Given::Written(String::new()),
                            },
                            Input::Value(value) => Given::Written(value.to_string()),
                            Input::Path(steps) => Given::Path(steps.clone()),
                        };
                        (name.clone(), given)
                    })
                    .collect(),
            })
            .collect(),
    }
}

impl<H: HtmlHost> HtmlMount<H> {
    /// An empty mount of a view whose chains stand as `places` says: the
    /// mount the edits come from was made with `places.chains()`. A view
    /// any of whose templates was read under another display's policy
    /// than `ui`, [`Html`]'s, is refused: a page draws only what its own
    /// policy read.
    pub fn new(host: H, places: Places) -> Result<Self, HtmlError> {
        // A template read under another display's policy holds names the
        // page's was never asked about: `[:script …]` under a terminal's.
        let others: Vec<&String> = places
            .displays()
            .iter()
            .filter(|display| display.as_str() != UI)
            .collect();
        if !others.is_empty() || places.displays().is_empty() {
            return Err(HtmlError::Unchecked(places.displays().clone()));
        }
        Ok(Self {
            host,
            places,
            rows: BTreeMap::new(),
        })
    }

    /// The host after the applied edits.
    pub fn host(&self) -> &H {
        &self.host
    }

    /// The host, to take what it recorded: a wire host's ops.
    pub fn host_mut(&mut self) -> &mut H {
        &mut self.host
    }

    /// The host, the mount given up: what a disconnected element gives
    /// back.
    pub fn into_host(self) -> H {
        self.host
    }

    /// The repeat a row at `path` is of.
    fn repeat(&self, path: &[Step]) -> Result<&Repeat, HtmlError> {
        let step = path.last().ok_or_else(|| missing(path))?;
        let chain = self
            .places
            .chains()
            .get(step.chain)
            .ok_or(HtmlError::UnknownChain(step.chain))?;
        self.places
            .get(&chain.id, path.len() - 1)
            .ok_or_else(|| HtmlError::NoRepeat {
                chain: chain.id.clone(),
                level: path.len() - 1,
            })
    }

    /// The node a row at `path` stands under, and the node it stands
    /// before: after the rows of its repeat with lesser keys, before the
    /// next of them, or else before what follows its slot.
    fn position(&self, path: &[Step]) -> Result<Position<H::Node>, HtmlError> {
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
        let element =
            parent
                .elements
                .get(&repeat.at)
                .cloned()
                .ok_or_else(|| HtmlError::NoElement {
                    row: parent_path.to_vec(),
                    at: repeat.at.clone(),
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
    ) -> Result<H::Node, HtmlError> {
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
    pub fn apply(&mut self, edits: &[Edit]) -> Result<(), HtmlError> {
        for edit in edits {
            match edit {
                Edit::Insert { path, holes, .. } => {
                    if self.rows.contains_key(path) {
                        return Err(HtmlError::Duplicate(path.clone()));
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
