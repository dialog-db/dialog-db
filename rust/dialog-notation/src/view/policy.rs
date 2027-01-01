//! What a renderer accepts of a view: the notation reads a template's
//! shape, and the renderer of the view's display says which names it
//! gives meaning to.
//!
//! Policies are kept per display. A view is read under the `ui` display
//! alone, a page's: within it the notation predefines no element or
//! attribute, and a tag or an attribute's name is data that it and the
//! mount layer carry. A renderer that refuses some supplies a [`Policy`]
//! for its display, and the template reader consults it wherever a
//! view's markup is read: where the view is defined, and where its
//! subscription is placed (`Places::shaped`). So an author is refused
//! while writing, and a select is refused before it mounts.
//!
//! The notation holds no policy of its own, and a template is read only
//! under one: a display no renderer gave a policy for is refused as
//! [`Error::Unchecked`](crate::Error), never accepted, so no template is
//! ever read unchecked. The HTML renderer's policy is
//! `dialog_html::policies()`.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use dialog_common::{ConditionalSend, ConditionalSync};

use crate::Error;
use crate::syntax::Syntax;
use crate::view::Attribute;
use crate::view::markup::Namespace;

/// The display a page renders, HTML's, and the one a view is read
/// under. That a view is `ui`'s is a proposal, the maintainer's to
/// confirm (`design/views/facets.md`); it is decided here alone.
pub const UI: &str = "ui";

/// What a renderer accepts of a template of its display.
pub trait Policy: Debug + ConditionalSend + ConditionalSync {
    /// Refuse the element `tree`, written `[:tag …]` and made in
    /// `namespace`, if the renderer does not accept it. A tag means another
    /// element in another namespace: `[:title …]` in a drawing is SVG's.
    fn element(&self, tag: &str, namespace: Namespace, tree: &Syntax) -> Result<(), Error>;

    /// Refuse the attribute `name` of an element `tag` made in `namespace`,
    /// with its value, if the renderer does not accept it.
    fn attribute(
        &self,
        tag: &str,
        namespace: Namespace,
        name: &str,
        value: &Attribute,
    ) -> Result<(), Error>;

    /// Refuse the element `tree`, written `[:tag …]`, made in `namespace`
    /// (`[:svg …]` and what it holds, or what an `:xmlns` says), if the
    /// renderer does not make elements of its display there: asked before
    /// [`element`](Policy::element) is. Only HTML's
    /// is accepted unless a policy says otherwise: a display's policy
    /// that draws SVG accepts SVG's.
    fn namespace(&self, tag: &str, namespace: Namespace, tree: &Syntax) -> Result<(), Error> {
        match namespace {
            Namespace::Html => Ok(()),
            Namespace::Svg => Err(Error::Refused(format!(
                "{tree}: [:{tag} …] would be made in SVG's namespace, \
                 and this display makes its elements in HTML's"
            ))),
        }
    }
}

/// The policy of each display that has one.
#[derive(Clone, Debug, Default)]
pub struct Policies {
    by_display: BTreeMap<String, Arc<dyn Policy>>,
    /// Whether a view's markup is not judged at all, [`Policies::unjudged`].
    unjudged: bool,
}

impl Policies {
    /// No policy for any display: every template is refused as
    /// unchecked.
    pub fn new() -> Self {
        Self::default()
    }

    /// Takes a view with any markup, for a search alone, which says what is
    /// stored: a document judged the markup where it wrote it, and a page does
    /// where it draws it.
    #[cfg(feature = "repository")]
    pub(crate) fn unjudged() -> Self {
        Policies {
            unjudged: true,
            ..Self::default()
        }
    }

    /// Whether a view is taken with any markup.
    pub(crate) fn takes_any(&self) -> bool {
        self.unjudged
    }

    /// These policies, with `policy` for `display`.
    pub fn with(mut self, display: &str, policy: impl Policy + 'static) -> Self {
        self.by_display
            .insert(display.to_string(), Arc::new(policy));
        self
    }

    /// The policy a template of `display` is read under, refused as
    /// unchecked where it has none.
    pub(crate) fn of(&self, display: &str) -> Result<&dyn Policy, Error> {
        self.by_display
            .get(display)
            .map(|policy| policy.as_ref())
            .ok_or_else(|| Error::Unchecked(display.to_string()))
    }
}

/// For the notation's own unit tests alone: a policy that accepts every
/// name, supplied for `ui` where a unit test reads a `ui` view and is
/// about something other than what a renderer accepts. Not compiled
/// outside them, so no embedder takes it as a default.
#[cfg(test)]
pub(crate) mod for_unit_tests {
    use super::*;

    /// Accepts every element and attribute.
    #[derive(Clone, Copy, Debug)]
    pub(crate) struct AcceptsEveryNameForUnitTests;

    impl Policy for AcceptsEveryNameForUnitTests {
        fn element(&self, _: &str, _: Namespace, _: &Syntax) -> Result<(), Error> {
            Ok(())
        }

        fn attribute(&self, _: &str, _: Namespace, _: &str, _: &Attribute) -> Result<(), Error> {
            Ok(())
        }

        fn namespace(&self, _: &str, _: Namespace, _: &Syntax) -> Result<(), Error> {
            Ok(())
        }
    }

    /// Policies that accept every `ui` name.
    pub(crate) fn policies() -> Policies {
        Policies::new().with(UI, AcceptsEveryNameForUnitTests)
    }
}
