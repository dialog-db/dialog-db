//! Built-in macros: a written form expanded by Rust, behind the
//! interface a rule about syntax has. A rule about syntax takes a form
//! and gives the form it becomes, or a refusal at a part of it; so does
//! a [`Macro`]. It is registered by the word it expands,
//! [`Rules::with_macro`](super::Rules::with_macro), and is tried at each
//! step before the rules about syntax, so a later phase sees only what
//! it gave: no phase after expansion asks which macro a form was.
//!
//! A built-in macro exists for what a rule about syntax cannot say. A
//! display macro is the case it was made for: `(view/html head
//! premise…)` checks the markup and the handlers of a page's view, the
//! vocabulary of the HTML display, and expands to a `concept`
//! (`super::super::view`). A second display is a second macro with its
//! own checks and no change to the first, and a host crate may supply
//! one through [`Analyzer::with_macro`](crate::Analyzer::with_macro).
//!
//! What a macro checks needing the claims a document declares, the
//! command a handler posts and the types of its fields, it checks in
//! [`Macro::check`], which the analyzer asks once the claims of the
//! document are declared, at check time: expansion runs before then,
//! and runs again whenever a form is expanded, so it is given no claims.

use std::fmt::Debug;

use dialog_common::{ConditionalSend, ConditionalSync};

use crate::syntax::Syntax;

use super::super::Refusal;
use super::super::claim::Relations;

/// A written form expanded by Rust: the word it expands, the step it
/// takes, and what it checks once the claims are declared.
///
/// A document checked form by form gives a walk taken before by the same
/// rules again rather than walk it anew, so [`Macro::expand`] may be
/// called fewer times than a form is walked: it should give what it
/// gives from the form alone.
pub trait Macro: Debug + ConditionalSend + ConditionalSync {
    /// The word of the forms it expands, `view/html`: a form that
    /// applies it, `(view/html …)`, is the macro's.
    fn word(&self) -> &str;

    /// The form `form`, one of [`word`](Self::word), becomes: one step,
    /// after which the rules about syntax and the macros go on with what
    /// it gave. A refusal says the part of `form` it is of, by the way to
    /// it.
    fn expand(&self, form: &Syntax) -> Result<Syntax, Refusal>;

    /// Refuse `form`, one of [`word`](Self::word) as it was given to
    /// [`expand`](Self::expand), for what the claims `relations` declare
    /// of it. Asked at check time, once a document's claims are declared,
    /// of every form the macro expanded. A refusal says the part of
    /// `form` it is of. Accepts everything unless a macro says otherwise.
    fn check(&self, form: &Syntax, relations: &Relations) -> Result<(), Refusal> {
        let _ = (form, relations);
        Ok(())
    }

    /// Every refusal [`check`](Self::check) has of `form`, which a check
    /// of a document says: that one, where a macro does not say more.
    fn refusals(&self, form: &Syntax, relations: &Relations) -> Vec<Refusal> {
        self.check(form, relations).err().into_iter().collect()
    }
}
