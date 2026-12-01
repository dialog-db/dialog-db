//! What a renderer accepts of a view: the notation reads a template's
//! shape, and the renderer of the template's facet says which names it
//! gives meaning to.
//!
//! A view is written per facet, `ui` for HTML and `tui` for a terminal,
//! each with its own elements and attributes. The notation predefines
//! none: a tag or an attribute's name is data that it and the mount
//! layer carry. A renderer that refuses some supplies a [`Policy`] for
//! its facet, and the template reader consults it wherever it reads a
//! template of that facet, when a view is checked and when it is laid
//! out. So an author is refused while writing, and a replica refuses a
//! view it was synced before it mounts it.
//!
//! A facet with no policy accepts any name, but one: [`UI`], the facet
//! a page renders, is read only under a policy. Read with none, it is
//! refused as [`Error::Unchecked`](crate::Error::Unchecked), so that no
//! `ui` template is ever read unchecked.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::Arc;

use dialog_common::{ConditionalSend, ConditionalSync};

use crate::Error;
use crate::syntax::Syntax;
use crate::view::Attribute;

/// The facet a page renders, HTML's, and the facet of a view written
/// with no `facet:`.
pub const UI: &str = "ui";

/// What a renderer accepts of a template of its facet.
pub trait Policy: Debug + ConditionalSend + ConditionalSync {
    /// Refuse the element `tree`, written `[:tag …]`, if the renderer
    /// does not accept it.
    fn element(&self, tag: &str, tree: &Syntax) -> Result<(), Error>;

    /// Refuse the attribute `name` of an element `tag`, with its value,
    /// if the renderer does not accept it.
    fn attribute(&self, tag: &str, name: &str, value: &Attribute) -> Result<(), Error>;
}

/// The policy of each facet that has one.
#[derive(Clone, Debug, Default)]
pub struct Policies {
    by_facet: BTreeMap<String, Arc<dyn Policy>>,
}

impl Policies {
    /// No policy for any facet: every facet but [`UI`] accepts any name,
    /// and a `ui` template is refused.
    pub fn new() -> Self {
        Self::default()
    }

    /// The policies the crate's own renderers supply: with the
    /// `repository` feature, the HTML renderer's for [`UI`]; none
    /// without it.
    pub fn standard() -> Self {
        #[cfg(feature = "repository")]
        {
            Self::new().with(UI, crate::view::html::policy::Html)
        }
        #[cfg(not(feature = "repository"))]
        {
            Self::new()
        }
    }

    /// These policies, with `policy` for `facet`.
    pub fn with(mut self, facet: &str, policy: impl Policy + 'static) -> Self {
        self.by_facet.insert(facet.to_string(), Arc::new(policy));
        self
    }

    /// The policy a template of `facet` is read under: `None` where any
    /// name is accepted, and refused for [`UI`] with no policy.
    pub(crate) fn of(&self, facet: &str) -> Result<Option<&dyn Policy>, Error> {
        match self.by_facet.get(facet) {
            Some(policy) => Ok(Some(policy.as_ref())),
            None if facet == UI => Err(Error::Unchecked(facet.to_string())),
            None => Ok(None),
        }
    }
}
