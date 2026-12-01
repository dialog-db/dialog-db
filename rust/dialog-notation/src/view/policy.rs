//! What a renderer accepts of a view: the notation reads a template's
//! shape, and the renderer of the view's display says which names it
//! gives meaning to.
//!
//! A view is an ordinary query, written per display, `ui` for a page and
//! `tui` for a terminal, by a `display:` term in its head. Within a
//! display the notation predefines no element or attribute: a tag or an
//! attribute's name is data that it and the mount layer carry. A renderer
//! that refuses some supplies a [`Policy`] for its display, and the
//! template reader consults it wherever a template of that display is
//! read: where the view is defined, for a display its head writes, and
//! where it is laid out, for a display its ask gives. So an author is
//! refused while writing, and an ask is refused before it mounts.
//!
//! The notation holds no policy of its own. A display with none accepts
//! any name, but one: [`UI`], the display a page renders, is read only
//! under a policy. Read with none, it is refused as
//! [`Error::Unchecked`](crate::Error::Unchecked), never accepted, so no
//! `ui` template is ever read unchecked. The HTML renderer's policy is
//! `dialog_html::policies()`.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use dialog_common::{ConditionalSend, ConditionalSync};

use crate::Error;
use crate::syntax::Syntax;
use crate::view::Attribute;

/// The display a page renders, HTML's, and the display of a view whose
/// head writes no `display:`. That a view with none is `ui`'s is a
/// proposal, the maintainer's to confirm (`design/views/facets.md`); it
/// is decided here alone.
pub const UI: &str = "ui";

/// What a renderer accepts of a template of its display.
pub trait Policy: Debug + ConditionalSend + ConditionalSync {
    /// Refuse the element `tree`, written `[:tag …]`, if the renderer
    /// does not accept it.
    fn element(&self, tag: &str, tree: &Syntax) -> Result<(), Error>;

    /// Refuse the attribute `name` of an element `tag`, with its value,
    /// if the renderer does not accept it.
    fn attribute(&self, tag: &str, name: &str, value: &Attribute) -> Result<(), Error>;
}

/// The policy of each display that has one.
#[derive(Clone, Debug, Default)]
pub struct Policies {
    by_display: BTreeMap<String, Arc<dyn Policy>>,
}

impl Policies {
    /// No policy for any display: every display but [`UI`] accepts any
    /// name, and a `ui` template is refused as unchecked.
    pub fn new() -> Self {
        Self::default()
    }

    /// These policies, with `policy` for `display`.
    pub fn with(mut self, display: &str, policy: impl Policy + 'static) -> Self {
        self.by_display
            .insert(display.to_string(), Arc::new(policy));
        self
    }

    /// The policy a template of `display` is read under: `None` where any
    /// name is accepted, and refused for [`UI`] with no policy.
    pub(crate) fn of(&self, display: &str) -> Result<Option<&dyn Policy>, Error> {
        match self.by_display.get(display) {
            Some(policy) => Ok(Some(policy.as_ref())),
            None if display == UI => Err(Error::Unchecked(display.to_string())),
            None => Ok(None),
        }
    }
}

/// The display a view's head writes: `Some` of a constant, `display:
/// :tui`, or [`UI`] where it writes none; `None` where it is a variable,
/// given by the ask.
pub(crate) fn display_of(head: &Syntax) -> Option<String> {
    match head
        .operand()
        .and_then(|operand| operand.terms.get("display"))
    {
        None => Some(UI.to_string()),
        Some(Syntax::Constant(dialog_corpus::Value::String(display))) => Some(display.clone()),
        Some(term) => term.keyword().map(str::to_string),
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
        fn element(&self, _: &str, _: &Syntax) -> Result<(), Error> {
            Ok(())
        }

        fn attribute(&self, _: &str, _: &str, _: &Attribute) -> Result<(), Error> {
            Ok(())
        }
    }

    /// Policies that accept every `ui` name.
    pub(crate) fn policies() -> Policies {
        Policies::new().with(UI, AcceptsEveryNameForUnitTests)
    }
}
