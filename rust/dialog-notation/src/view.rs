//! Markup: what a query whose answer is a view says, and how a back end
//! keeps it.
//!
//! A query answers with markup when its body says `(view ?x template)`:
//!
//! ```clj
//! (query (todo/row ?t list: ?l is: ?row)
//!   (todo ?t list: ?l title: ?title)
//!   (todo/chip ?t is: (distinct ?chips))
//!   (view ?row [:li ?title ?chips]))
//! ```
//!
//! The template is Hiccup: an element is `[:tag {attributes} child…]`,
//! with events inline as `:on/<type>`, each the command it posts. A
//! variable is a value the query binds, or the markup of a query it
//! collects, which stands there as children, in the order of their keys.
//! The crate reads one into a tree of its own and keeps it.
//!
//! A [`Plan`](crate::Plan) lays a query and every query it collects out
//! in layers, each a query of its own, and the tree keeps their
//! instances from the rows of those queries as they come and go, and
//! says each change as [`Patch`]es. No value is folded. The Dialog-DB back end,
//! [`compile`](crate::compile()), gives a query whose answer is markup as
//! its plan.
//!
//! A view is written per facet, `ui` for a page and `tui` for a
//! terminal, `(view ?row [:line ?title] facet: :tui)`, and a `select`
//! asks for one, `ui` where it names none. Within a facet a template's
//! tags and attributes are data: the notation reads their shape, and the
//! renderer of the facet says which names it accepts through its
//! [`policy`]. A row's values come from any writer of the branch, so the
//! HTML renderer's policy for `ui`, `html::policy`, refuses the shapes
//! through which they would reach script. It is a refusal of known
//! dangerous shapes and no sanitizer: the back end stays the boundary.
//! It escapes every text and attribute value it writes and sets them as
//! text and attributes, never as markup. An attribute's name such as
//! `innerHTML` passes the checks: it is safe only where the renderer
//! sets attributes, never properties of the element by the attribute's
//! name.

#[cfg(feature = "repository")]
pub mod html;
#[cfg(feature = "repository")]
pub mod levels;
mod markup;
pub mod mount;
#[cfg(feature = "markup")]
pub mod places;
pub(crate) mod plan;
#[cfg(feature = "markup")]
pub mod policy;
#[cfg(not(feature = "markup"))]
pub(crate) mod policy;
pub(crate) mod tree;

/// A template's checked tree and the reading of one, for a renderer,
/// with the `markup` feature; it walks it from [`places`]. An embedder
/// renders a view with `answer` or keeps one with `Live::watch`, with
/// the `repository` feature.
#[cfg(feature = "markup")]
pub use markup::{
    Attribute, CALLED, Element, Event, Input, Node, Piece, events, template, variables,
};
#[cfg(not(feature = "markup"))]
pub(crate) use markup::{
    Attribute, CALLED, Element, Input, Node, Piece, events, template, variables,
};

pub use tree::{Address, Content, Given, Patch, Posted, Rendered, Shown, Slot};
/// What keeps a view's tree from rows handed to it, for a driver of its
/// own and for the tests; [`Live::watch`](crate::live::Live::watch)
/// keeps one itself.
#[cfg(feature = "inspect")]
pub use tree::{Change, Counts, Maintainer, Row, render};
