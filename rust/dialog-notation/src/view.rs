//! Markup: what a view says, and how a back end keeps it.
//!
//! A view is a rule whose value is markup, kept as the shape of that
//! value (`design/views/differential-subscriptions.md`):
//!
//! ```clj
//! (view/html (?l :todo/list ?html)
//!   (?l :list/name _)
//!   (?t :todo/title ?title)
//!   (?html = [:ul ... (distinct [:li ?title])]))
//! ```
//!
//! The template is Hiccup: an element is `[:tag {attributes} child…]`,
//! with events inline as `:on<kind>`, each the command it posts. A
//! variable is a value the view binds, or the markup of a view it
//! places. A select of a view is the fold of its subscription's first
//! frame; [`Live::watch`](crate::live::Live::watch) keeps it, and a
//! [`Mount`](mount::Mount) turns each frame into edits by key path.
//!
//! A row's values come from any writer of the branch. A template makes
//! only the elements of one flat table, `ELEMENTS`: the HTML elements of
//! sections and text, lists, tables, forms and media, and custom
//! elements, which the page defines. Every other element is refused,
//! SVG and MathML among them. Of the attributes, it refuses the shapes
//! known to let a row's values reach script: a name or local name
//! `on…` that is no `on/` event, `xml/base`, `srcdoc`, a `style` a value
//! writes, and an attribute that takes a URL (`URLS`) unless fixed text
//! settles its scheme as `http`, `https` or `mailto` or starts it with
//! a path, a query or a fragment (`/`, `?`, `#`), a constant included.
//! A `srcset` a value is written into is refused, since each of its URLs
//! follows a comma; a constant one has each of its URLs checked. Names
//! are compared in any case, a namespaced one written with `/` as the
//! page reads it, `xlink:href`, and a fixed start with a control
//! character or a space is refused. This is a refusal of known dangerous shapes and no
//! sanitizer: the back end stays the boundary. It escapes every text and
//! attribute value it writes and sets them as text and attributes, never
//! as markup. An attribute's name such as `innerHTML` passes the checks
//! here: it is safe only where the renderer sets attributes, never
//! properties of the element by the attribute's name.

#[cfg(feature = "repository")]
pub(crate) mod answering;
#[cfg(feature = "repository")]
pub mod followed;
#[cfg(feature = "repository")]
pub(crate) mod kept;
#[cfg(feature = "repository")]
pub mod leveled;
pub mod lower;
pub(crate) mod markup;
pub mod mount;
#[cfg(feature = "markup")]
pub mod places;
// The check lays a view's places out, so what a page could not place is
// refused there; a renderer reads them only with `markup`.
#[cfg(not(feature = "markup"))]
#[allow(dead_code)]
pub(crate) mod places;
pub(crate) mod plan;
#[cfg(feature = "markup")]
pub mod policy;
#[cfg(not(feature = "markup"))]
pub(crate) mod policy;
pub mod shape;
pub(crate) mod stored;
#[cfg(feature = "repository")]
pub(crate) mod synced;

pub(crate) use markup::shape;
/// A template's checked tree and the reading of one, for a renderer,
/// with the `markup` feature; it walks it from [`places`]. An embedder
/// renders a view with `answer` or keeps one with `Live::watch`, with
/// the `repository` feature.
#[cfg(feature = "markup")]
pub use markup::{
    Attribute, Element, Event, Input, Node, Piece, attribute, events, template, variables,
};
#[cfg(not(feature = "markup"))]
pub(crate) use markup::{Attribute, Element, Input, Node, Piece, events, template};
/// The namespace a template's element is made in, which a display's
/// [`policy::Policy`] accepts or refuses.
pub use markup::{HTML_NAMESPACE, Namespace, SVG_NAMESPACE};

use dialog_corpus::Value;

/// A value as a view shows it, for a renderer filling a hole: text as
/// it is, an entity by its URI, a case of a listing by its name, `open`
/// for `:open`, which is kept as the entity `open:`, and a number as
/// written.
pub fn text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Entity(entity) => {
            let uri = entity.to_string();
            match uri.strip_suffix(':') {
                Some(name) if !name.is_empty() && !name.contains(':') => name.to_string(),
                _ => uri,
            }
        }
        Value::Boolean(truth) => truth.to_string(),
        Value::UnsignedInt(number) => number.to_string(),
        Value::SignedInt(number) => number.to_string(),
        Value::Float(number) => number.to_string(),
        // As the float that is the same number when there is one, and
        // otherwise by every digit it has.
        Value::Decimal(decimal) => match crate::syntax::written_decimal(value) {
            Some(float) => float.to_string(),
            None => crate::syntax::digits(value).unwrap_or_else(|| decimal.to_string()),
        },
        Value::Symbol(symbol) => symbol.to_string(),
        // As an answer says it: `[1 2]`, `'(app/greet ?who)`, and bytes by
        // their numbers, `[1 2]`.
        Value::Composite(_) | Value::Bytes(_) | Value::Record(_) => {
            crate::compile::written(value).to_string()
        }
    }
}
