//! The policy for a terminal's display.

use dialog_notation::view::Attribute;
use dialog_notation::view::policy::{Policies, Policy};
use dialog_notation::{Error, Syntax};

/// The display a terminal renders.
pub const TUI: &str = "tui";

/// Terminal templates accept any element and attribute name. Cell painting
/// handles control characters in content from templates and live rows.
#[derive(Clone, Copy, Debug)]
pub struct Terminal;

impl Policy for Terminal {
    fn element(&self, _: &str, _: &Syntax) -> Result<(), Error> {
        Ok(())
    }

    fn attribute(&self, _: &str, _: &str, _: &Attribute) -> Result<(), Error> {
        Ok(())
    }
}

/// A policy registry for an embedder that draws terminal views.
pub fn policies() -> Policies {
    Policies::new().with(TUI, Terminal)
}
