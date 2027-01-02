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
//! Without it, a view is refused where it is defined, as
//! `Error::Unchecked("ui")`: a template is read under a policy or not at
//! all.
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
//!   - a hyphenated name that is not `data-…`, `aria-…`, HTML's own, or
//!     one the page lists for its custom element ([`Html::listing`]), or on
//!     an element that is not the page's ([`Html::owning`]), neither of which
//!     takes `x-…`, `hx-…`, `v-…` or `ng-…`: htmx's `hx-get`, `hx-post`, `hx-vals`, `hx-on`; Alpine's
//!     `x-data`, `x-init`, `x-bind`; Vue's `v-bind`; `ng-click`;
//!   - any name with `:`, `@` or an empty segment: `hx-on:click`,
//!     `@click`, `data-hx-on--click`.
//! - **Refused as a handler:** a name whose first segment starts `on`,
//!   or with a later segment `on` itself: `onclick`, Datastar's
//!   `data-on-click`, htmx's `data-hx-on`. A view's handler, a send
//!   under `:onclick`, is taken from the attributes as the element's
//!   event before this rule reads them; what is left under such a name,
//!   `:onclick "alert(1)"`, is script.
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
use dialog_notation::Syntax;
use dialog_notation::view::mount::{Edit, Holes, Path, RowKey, Step};
use dialog_notation::view::places::{Lands, Places, Repeat};
use dialog_notation::view::text as shown_as;
use dialog_notation::view::{Attribute, Element, Input, Node, Piece};

mod event;
pub mod policy;
pub use event::{Binding, Command, Datum, Field, Fired, Property, Read, Refused, SendError};
pub use policy::{Html, policies};

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod browser;
mod string;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use browser::BrowserHost;
pub use string::{StringHost, render};
#[cfg(feature = "wire")]
pub mod wire;

/// The namespace a page makes an element in, as a template's reading
/// gives it ([`dialog_notation::view::Namespace`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "wire", derive(serde::Serialize, serde::Deserialize))]
pub enum Namespace {
    /// HTML's.
    #[default]
    Html,
    /// SVG's, `http://www.w3.org/2000/svg`.
    Svg,
}

impl From<dialog_notation::view::Namespace> for Namespace {
    fn from(namespace: dialog_notation::view::Namespace) -> Self {
        match namespace {
            dialog_notation::view::Namespace::Html => Namespace::Html,
            dialog_notation::view::Namespace::Svg => Namespace::Svg,
        }
    }
}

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
        /// The namespace a page makes it in: SVG's for `[:circle …]` in
        /// an SVG drawing, HTML's otherwise.
        #[cfg_attr(feature = "wire", serde(default))]
        namespace: Namespace,
        /// HTML attributes, each by its name: its value, or `None` where
        /// the view says it is not there, a variable written whole being
        /// `false` or having no value.
        attributes: Vec<(String, Option<String>)>,
        /// The events the element binds: what to read off each, under the
        /// id the mount issued for it. No command and no row value.
        events: Vec<Binding>,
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
    /// [`create`](Self::create) of the outermost node of a row, which its
    /// repeat's `chain` and its `key` tell from every other row under the
    /// same one: for a host whose page outlives it, and has to know again
    /// whose row it shows.
    fn create_row(
        &mut self,
        value: HtmlNode,
        _chain: &str,
        _key: &RowKey,
    ) -> Result<Self::Node, HtmlError> {
        self.create(value)
    }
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
    /// The ids of each element's events, by its path, in the order the
    /// element writes them: issued when it is drawn and kept across a
    /// `Set`.
    bindings: BTreeMap<Vec<usize>, Vec<u32>>,
    /// The elements drawn without a value the row has for them.
    left: BTreeSet<Vec<usize>>,
}

/// Applies a mount's edits to an HTML host: each row is drawn from its
/// repeat's markup in [`Places`], its holes filled, and placed where its
/// repeat stands in the row above it, after the sibling the edit names.
/// A move places the node the host already holds, with everything under
/// it. On an error, discard the mount and start again from a snapshot.
pub struct HtmlMount<H: HtmlHost> {
    host: H,
    places: Places,
    rows: BTreeMap<Path, Row<H::Node>>,
    /// The keys of the rows of each repeat under each row, in the order
    /// they stand: by the row above and the chain.
    shown: BTreeMap<(Path, usize), Vec<RowKey>>,
    /// Each binding drawn and not yet ended: the row it is in, its
    /// element's path there, and the event's index on the element.
    bound: BTreeMap<u32, (Path, Vec<usize>, usize)>,
    /// The rows with an element drawn without a value they have for it.
    left: BTreeSet<Path>,
    /// The next id to issue: every id below it was issued.
    next: u32,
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

/// A constant of a template as text: the text a row's value of the same
/// kind draws, so a keyword is drawn without its colon wherever the
/// template takes it from.
fn constant(term: &Syntax) -> String {
    match term {
        Syntax::Constant(value) => shown_as(value),
        other => other.to_string(),
    }
}

/// Whether an attribute reads a boolean as its text, `true` or `false`,
/// rather than by being there: ARIA's states and a page's data.
pub(crate) fn textual(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    name.starts_with("aria-") || name.starts_with("data-")
}

/// The boolean `on` as the attribute `name` holds it, written in the
/// template or bound by a row: `aria-pressed="false"` is a toggle that is
/// off, so a [`textual`] one is its text, and any other is there, empty, or
/// not there.
fn boolean(name: &str, on: bool) -> Option<String> {
    match (textual(name), on) {
        (true, on) => Some(on.to_string()),
        (false, true) => Some(String::new()),
        (false, false) => None,
    }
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

/// What the row of `holes` writes into the attribute `name`, `None` where it
/// is not there.
fn written(name: &str, attribute: &Attribute, holes: &Holes) -> Option<String> {
    let pieces = |pieces: &[Piece]| {
        let url = policy::takes_url(name);
        pieces
            .iter()
            .map(|piece| match piece {
                Piece::Text(text) => text.clone(),
                Piece::Value(value) if url => component(&constant(value)),
                Piece::Value(value) => constant(value),
                Piece::Variable(field) if url => component(&shown(holes, field)),
                Piece::Variable(field) => shown(holes, field),
            })
            .collect::<String>()
    };
    match attribute.shown() {
        _ if lacks(attribute, holes) => None,
        Attribute::Text(text) => Some(text.clone()),
        Attribute::Value(Syntax::Constant(Value::Boolean(on))) => boolean(name, *on),
        Attribute::Value(value) => Some(constant(value)),
        Attribute::Variable(field) => match holes.get(field).cloned().flatten() {
            None => None,
            Some(Value::Boolean(on)) => boolean(name, on),
            Some(value) => Some(shown_as(&value)),
        },
        Attribute::Parts(parts) => Some(pieces(parts)),
        Attribute::Present => boolean(name, true),
        Attribute::Style(properties) => {
            let (style, _) = styled(properties, holes);
            (!style.is_empty()).then_some(style)
        }
        // What `shown` never gives.
        Attribute::Option(..) => None,
    }
}

/// The style that `properties` are for the row of `holes`, `--col-w: 240px`,
/// and beside it each value that is not written, since a page could load what
/// it names, or it would not end where its property does. A property with no
/// value is left out.
fn styled(properties: &[(String, Attribute)], holes: &Holes) -> (String, Vec<String>) {
    let (mut style, mut left) = (Vec::new(), Vec::new());
    for (property, value) in properties {
        // As the attribute it is in: `background` is a property here, and not
        // the attribute that takes a URL.
        let value = written("style", value, holes).filter(|value| !value.is_empty());
        let Some(value) = value else {
            continue;
        };
        let drawn = policy::style::holds(&value);
        let said = format!("{property}: {value}");
        if drawn { &mut style } else { &mut left }.push(said);
    }
    (style.join("; "), left)
}

/// What a row has for the attribute `name` of `element` that a page leaves out
/// of `value`, what [`written`] gives.
fn omitted(
    element: &Element,
    name: &str,
    attribute: &Attribute,
    value: Option<&str>,
    holes: &Holes,
) -> Vec<String> {
    match attribute.shown() {
        _ if lacks(attribute, holes) => Vec::new(),
        Attribute::Style(properties) => styled(properties, holes).1,
        _ => value
            .filter(|value| !draws(element, name, value))
            .map(str::to_string)
            .into_iter()
            .collect(),
    }
}

/// Whether a page writes `value` into the attribute `name` of `element`.
fn draws(element: &Element, name: &str, value: &str) -> bool {
    element.namespace != dialog_notation::view::Namespace::Svg || policy::svg::draws(name, value)
}

/// A value of a row that the page leaves out of a drawing or a style, since a
/// page could load what it names, or it is no clip or mask, or would not end
/// where its property does: [`HtmlMount::left_out`].
#[derive(Clone, Debug, PartialEq)]
pub struct LeftOut {
    /// The row it is in.
    pub path: Path,
    /// The element it was for, `rect`.
    pub tag: String,
    /// The attribute it was for, `fill`.
    pub attribute: String,
    /// The value, as it would have been written: in a style with its property,
    /// `--tone: url(…)`.
    pub value: String,
}

impl std::fmt::Display for LeftOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Whoever synced it chose its length.
        const SAID: usize = 80;
        let said: String = self.value.chars().take(SAID).collect();
        let more = if said.len() < self.value.len() {
            "…"
        } else {
            ""
        };
        write!(
            f,
            "`:{}` of `[:{} …]` is left out, {said:?}{more}: {}",
            self.attribute,
            self.tag,
            if self.attribute == "style" {
                policy::style::TAKES
            } else {
                policy::svg::takes(&self.attribute)
            }
        )
    }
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
/// It follows the rule of the display element it was modelled on in
/// deciding by the value's type, not
/// by a name list, and differs from it where that rule loses the page's
/// state:
/// - That element assigns a non-text value as a property alone, so
///   `checked={done}` never reflects to the attribute and the two drift
///   apart. Here a boolean is the attribute there or not, and the host
///   sets the live property of `checked` and `selected` as well, the only
///   ones whose attribute stops driving what the page shows.
/// - That element assigns text as a property where the element has one,
///   so the text `false` reaching `hidden` turns it on. Here text is an
///   attribute, and only the `value` property is set from it: only a
///   boolean `false` takes an attribute off.
/// - Removing an attribute after a person ticked a box leaves it ticked
///   there; here the host sets the property too.
/// - A part with no value in an attribute written as parts is written
///   empty here; that element leaves the attribute as it was until the
///   part comes.
///
/// Each of the element's events is bound under the id of `ids` at its
/// index: the page is told what to read off it, and nothing of the
/// command.
///
/// Beside it, whether it is drawn without a value the row has for it.
fn local(element: &Element, holes: &Holes, ids: &[u32]) -> Result<(HtmlNode, bool), HtmlError> {
    let mut left = false;
    let node = HtmlNode::Element {
        tag: element.tag.clone(),
        namespace: element.namespace.into(),
        attributes: element
            .attributes
            .iter()
            .map(|(name, attribute)| {
                let value = written(name, attribute, holes);
                // A row's paint, clip or mask could name what a page would
                // load: a drawing is made without it, as a style is without a
                // property, and [`HtmlMount::left_out`] says so.
                left |= !omitted(element, name, attribute, value.as_deref(), holes).is_empty();
                let value = value.filter(|value| draws(element, name, value));
                (name.clone(), value)
            })
            .collect(),
        events: element
            .events
            .iter()
            .zip(ids)
            // A handler that needs what is missing is not bound.
            .filter(|(event, _)| there(&event.needs, holes))
            .map(|(event, id)| {
                let reads = event
                    .fields
                    .iter()
                    .filter_map(|(_, input)| match input {
                        Input::Path(steps) => Some(Read::of(steps).ok_or_else(|| {
                            HtmlError::Host(format!(
                                "read `.{}` off an event, which is no read a page gives",
                                steps.join(".")
                            ))
                        })),
                        _ => None,
                    })
                    .collect::<Result<_, _>>()?;
                let posts = event.command.is_some() && there(&event.sends, holes);
                Ok(Binding {
                    kind: event.kind.clone(),
                    binding: *id,
                    reads,
                    posts,
                    command: posts.then(|| event::posts(event, holes)).flatten(),
                    prevent_default: event.prevent_default,
                    stop_propagation: event.stop_propagation,
                })
            })
            .collect::<Result<_, HtmlError>>()?,
    };
    Ok((node, left))
}

/// Whether each of `needs` has a value in `holes`.
fn there(needs: &[String], holes: &Holes) -> bool {
    needs
        .iter()
        .all(|field| matches!(holes.get(field), Some(Some(_))))
}

/// Whether `attribute` is `(option …)` and lacks a value it needs.
fn lacks(attribute: &Attribute, holes: &Holes) -> bool {
    match attribute {
        Attribute::Option(needs, shown) => !there(needs, holes) || lacks(shown, holes),
        _ => false,
    }
}

impl<H: HtmlHost> HtmlMount<H> {
    /// An empty mount of a view whose chains stand as `places` says: the
    /// mount the edits come from was made with `places.chains()`. Every
    /// view is read under the `ui` policy, [`Html`]'s, where it is
    /// defined, so a page draws only what its own policy read.
    pub fn new(host: H, places: Places) -> Result<Self, HtmlError> {
        Ok(Self {
            host,
            places,
            rows: BTreeMap::new(),
            shown: BTreeMap::new(),
            bound: BTreeMap::new(),
            left: BTreeSet::new(),
            next: 0,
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

    /// The values the rows on the page have that it draws their elements
    /// without, row by row: a paint, a clip, a mask or a style's property from
    /// a fact that could load something. It says what stands now, so one that
    /// is written again is said no more. Only the rows that have one are
    /// looked at, so a page may ask after every edit.
    pub fn left_out(&self) -> Result<Vec<LeftOut>, HtmlError> {
        let mut found = Vec::new();
        for path in &self.left {
            let row = self.rows.get(path).ok_or_else(|| missing(path))?;
            let markup = &self.repeat(path)?.markup;
            let drawn = row.left.iter().filter_map(|at| element_at(markup, at));
            for element in drawn {
                for (name, attribute) in &element.attributes {
                    let value = written(name, attribute, &row.holes);
                    let value = value.as_deref();
                    for value in omitted(element, name, attribute, value, &row.holes) {
                        found.push(LeftOut {
                            path: path.clone(),
                            tag: element.tag.clone(),
                            attribute: name.clone(),
                            value,
                        });
                    }
                }
            }
        }
        Ok(found)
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
    /// before: the next row of its repeat as they stand, or else what
    /// follows its slot.
    fn position(&self, path: &[Step]) -> Result<Position<H::Node>, HtmlError> {
        let repeat = self.repeat(path)?;
        let (step, parent_path) = path.split_last().ok_or_else(|| missing(path))?;
        let siblings = self
            .shown
            .get(&(parent_path.to_vec(), step.chain))
            .and_then(|keys| {
                let at = keys.iter().position(|key| *key == step.key)?;
                keys.get(at + 1)
            })
            .and_then(|next| {
                let mut sibling = parent_path.to_vec();
                sibling.push(Step {
                    chain: step.chain,
                    key: next.clone(),
                });
                self.rows.get(&sibling)?.elements.get(&Vec::new()).cloned()
            });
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
            // The first row that repeat shows, in the order it shows them.
            let first = self
                .shown
                .range((parent_path.to_vec(), 0)..=(parent_path.to_vec(), usize::MAX))
                .filter(|((_, chain), _)| *chain != step.chain)
                .find_map(|((_, chain), keys)| {
                    let mut first = parent_path.to_vec();
                    first.push(Step {
                        chain: *chain,
                        key: keys.first()?.clone(),
                    });
                    self.repeat(&first)
                        .is_ok_and(|other| other.at == repeat.at && other.slot == slot)
                        .then(|| self.rows.get(&first)?.elements.get(&Vec::new()).cloned())
                        .flatten()
                });
            if first.is_some() {
                return Ok((Some(element), first));
            }
        }
        Ok((Some(element), None))
    }

    /// Stand the row at `path` among the rows of its repeat, after the
    /// one keyed `after`, or first.
    fn stand(&mut self, path: &[Step], after: Option<&RowKey>) -> Result<(), HtmlError> {
        let (step, parent) = path.split_last().ok_or_else(|| missing(path))?;
        let keys = self.shown.entry((parent.to_vec(), step.chain)).or_default();
        let at = match after {
            None => 0,
            Some(after) => {
                let mut sibling = parent.to_vec();
                sibling.push(Step {
                    chain: step.chain,
                    key: after.clone(),
                });
                keys.iter()
                    .position(|key| key == after)
                    .ok_or_else(|| missing(&sibling))?
                    + 1
            }
        };
        keys.insert(at, step.key.clone());
        Ok(())
    }

    /// Take the row at `path` from among the rows of its repeat.
    fn unstand(&mut self, path: &[Step]) {
        if let Some((step, parent)) = path.split_last()
            && let Some(keys) = self.shown.get_mut(&(parent.to_vec(), step.chain))
        {
            keys.retain(|key| *key != step.key);
        }
    }

    /// Draw the row's markup at `path` under `parent`, but for the
    /// children where a repeat below stands.
    fn draw(
        &mut self,
        path: &Path,
        element: &Element,
        at: Vec<usize>,
        cut: &[(Vec<usize>, usize)],
        row: &mut Row<H::Node>,
    ) -> Result<H::Node, HtmlError> {
        let ids: Vec<u32> = (0..element.events.len())
            .map(|index| {
                let id = self.next;
                self.next += 1;
                self.bound.insert(id, (path.clone(), at.clone(), index));
                id
            })
            .collect();
        let (drawn, left) = local(element, &row.holes, &ids)?;
        if left {
            row.left.insert(at.clone());
        }
        // The row's outermost element says whose row it is.
        let step = path.last().filter(|_| at.is_empty());
        let chain = step.and_then(|step| Some((self.places.chains().get(step.chain)?, &step.key)));
        let node = match chain {
            Some((chain, key)) => self.host.create_row(drawn, &chain.id, key)?,
            None => self.host.create(drawn)?,
        };
        row.bindings.insert(at.clone(), ids);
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
                    self.draw(path, child, below, cut, row)?
                }
                Node::Text(text) => {
                    let text = self.host.create(HtmlNode::Text(text.clone()))?;
                    row.texts.insert((at.clone(), index), text.clone());
                    text
                }
                Node::Value(value) => {
                    let text = self.host.create(HtmlNode::Text(constant(value)))?;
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

    /// The command a fired event posts, built from its binding as it
    /// stands: the row's values as they are now, a value the binding
    /// writes as it is, and what the page read in the order of the
    /// binding's reads. A field whose row value is absent is left out.
    ///
    /// A binding whose element is gone is refused as
    /// [`Refused::Stale`], one never issued as [`Refused::Unknown`], and
    /// one that posts nothing, `{:prevent-default true}`, as
    /// [`Refused::Silent`], since a page never sends it: none builds
    /// anything, for that element or another.
    pub fn fired(&self, fired: &Fired) -> Result<Command, Refused> {
        let stale = Refused::Stale(fired.binding);
        let Some((path, at, index)) = self.bound.get(&fired.binding) else {
            return Err(match fired.binding < self.next {
                true => stale,
                false => Refused::Unknown(fired.binding),
            });
        };
        let row = self.rows.get(path).ok_or_else(|| stale.clone())?;
        let repeat = self.repeat(path).map_err(|_| stale.clone())?;
        let event = element_at(&repeat.markup, at)
            .and_then(|element| element.events.get(*index))
            .ok_or_else(|| stale.clone())?;
        // Bound before what it needs was taken back.
        if !there(&event.needs, &row.holes) {
            return Err(stale);
        }
        let Some(name) = event
            .command
            .as_ref()
            .filter(|_| there(&event.sends, &row.holes))
        else {
            return Err(Refused::Silent(fired.binding));
        };
        let reads = event
            .fields
            .iter()
            .filter(|(_, input)| matches!(input, Input::Path(_)))
            .count();
        if reads != fired.data.len() {
            return Err(Refused::Shape {
                binding: fired.binding,
                reads,
                sent: fired.data.len(),
            });
        }
        let mut data = fired.data.iter();
        let fields = event
            .fields
            .iter()
            .filter_map(|(label, input)| {
                let field = match input {
                    Input::Variable(name) => Field::Value(row.holes.get(name).cloned().flatten()?),
                    Input::Value(Syntax::Constant(value)) => Field::Value(value.clone()),
                    // The notation takes a constant alone as a written
                    // value.
                    Input::Value(_) => return None,
                    Input::Path(_) => Field::Read(data.next()?.clone()),
                };
                Some((label.clone(), field))
            })
            .collect();
        Ok(Command {
            name: name.clone(),
            fields,
        })
    }

    /// The binding that posts what `fired` says its own did
    /// ([`Fired::command`]): the same command, with the same row values and
    /// the same reads, whatever stream `fired` is of and wherever the row
    /// stands by now. An event of another stream that names one by its number
    /// alone, or whose command no row posts any more, has none, and is never
    /// to be taken for another.
    pub fn posting(&self, fired: &Fired) -> Option<u32> {
        let command = fired.command.as_ref()?;
        let posts = |id: u32| {
            let (path, at, index) = self.bound.get(&id)?;
            let row = self.rows.get(path)?;
            let event = element_at(&self.repeat(path).ok()?.markup, at)?
                .events
                .get(*index)?;
            let bound = there(&event.needs, &row.holes) && there(&event.sends, &row.holes);
            bound.then(|| event::posts(event, &row.holes)).flatten()
        };
        std::iter::once(fired.binding)
            .chain(self.bound.keys().copied())
            .find(|id| posts(*id).as_ref() == Some(command))
    }

    /// The node of the element `binding` is bound on, where the binding
    /// stands.
    pub fn element_of(&self, binding: u32) -> Option<&H::Node> {
        let (path, at, _) = self.bound.get(&binding)?;
        self.rows.get(path)?.elements.get(at)
    }

    /// Set the element `binding` is bound on again, as the row's values
    /// draw it now: what a host does when the event it fired changed
    /// nothing that element shows, so a control a person typed into or
    /// ticked is put back to what the data says rather than keeping what
    /// was typed. Only a control is set, an `input`, `textarea` or
    /// `select`, the elements whose state a person changes in place. The
    /// node set, or `None` where the binding no longer stands, its
    /// element is gone, or it is no control: nothing is set.
    pub fn restore(&mut self, binding: u32) -> Result<Option<H::Node>, HtmlError> {
        let Some((path, at, _)) = self.bound.get(&binding).cloned() else {
            return Ok(None);
        };
        let repeat = self.repeat(&path)?.clone();
        let Some(row) = self.rows.get(&path) else {
            return Ok(None);
        };
        let (Some(node), Some(element)) = (row.elements.get(&at), element_at(&repeat.markup, &at))
        else {
            return Ok(None);
        };
        if !matches!(
            element.tag.to_ascii_lowercase().as_str(),
            "input" | "textarea" | "select"
        ) {
            return Ok(None);
        }
        let ids = row.bindings.get(&at).map(Vec::as_slice).unwrap_or_default();
        let (drawn, _) = local(element, &row.holes, ids)?;
        let node = node.clone();
        self.host.set(&node, drawn)?;
        Ok(Some(node))
    }

    /// Apply a mount's edits, in order. An edit that names a row not
    /// held is refused; the edits before it stay applied.
    pub fn apply(&mut self, edits: &[Edit]) -> Result<(), HtmlError> {
        for edit in edits {
            match edit {
                Edit::Insert { path, holes, after } => {
                    if self.rows.contains_key(path) {
                        return Err(HtmlError::Duplicate(path.clone()));
                    }
                    self.stand(path, after.as_ref())?;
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
                        bindings: BTreeMap::new(),
                        left: BTreeSet::new(),
                    };
                    let node = self.draw(path, &repeat.markup, Vec::new(), &cut, &mut row)?;
                    let (parent, before) = self.position(path)?;
                    self.host.place(&node, parent.as_ref(), before.as_ref())?;
                    if !row.left.is_empty() {
                        self.left.insert(path.clone());
                    }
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
                        let ids = row.bindings.get(&at).map(Vec::as_slice).unwrap_or_default();
                        let (drawn, left) = local(element, &row.holes, ids)?;
                        self.host.set(node, drawn)?;
                        if left {
                            row.left.insert(at);
                        } else {
                            row.left.remove(&at);
                        }
                    }
                    if row.left.is_empty() {
                        self.left.remove(path);
                    } else {
                        self.left.insert(path.clone());
                    }
                }
                Edit::Move { from, to, after } => {
                    self.unstand(from);
                    self.stand(to, after.as_ref())?;
                    if from != to {
                        let under: Vec<(Path, usize)> = self
                            .shown
                            .range((from.clone(), 0)..)
                            .take_while(|((held, _), _)| held.starts_with(from))
                            .map(|(key, _)| key.clone())
                            .collect();
                        for (held, chain) in under {
                            if let Some(keys) = self.shown.remove(&(held.clone(), chain)) {
                                let mut now = to.clone();
                                now.extend_from_slice(&held[from.len()..]);
                                self.shown.insert((now, chain), keys);
                            }
                        }
                    }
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
                            // Its bindings move with it, and keep their ids.
                            for id in row.bindings.values().flatten() {
                                if let Some(bound) = self.bound.get_mut(id) {
                                    bound.0 = now.clone();
                                }
                            }
                            if self.left.remove(&held) {
                                self.left.insert(now.clone());
                            }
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
                    self.unstand(path);
                    self.shown.retain(|(held, _), _| !held.starts_with(path));
                    let gone: Vec<Path> = self
                        .rows
                        .range(path.clone()..)
                        .take_while(|(held, _)| held.starts_with(path))
                        .map(|(held, _)| held.clone())
                        .collect();
                    for held in gone {
                        self.left.remove(&held);
                        // Its bindings end with it.
                        if let Some(row) = self.rows.remove(&held) {
                            for id in row.bindings.values().flatten() {
                                self.bound.remove(id);
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    }
}
