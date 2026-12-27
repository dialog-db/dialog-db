//! Diagnostics: what a phase has to say about a document, and where.
//!
//! Every phase can refuse a part of a document, and the analyzer can
//! also say something about a form without refusing it. Each is a
//! [`Diagnostic`]: a message, how much it matters, and where in the
//! document it is about, so an editor can show it there.
//!
//! The parser knows the text, so it says where as a [`Span`]. The
//! analyzer and the compiler know only trees, so they say the way to a
//! node, which the mapping the parser gave beside the trees
//! ([`Written`]) turns into a span.

use dialog_corpus::Entity;

use crate::written::{Path, Span, Written};
use crate::{Error, Syntax};

/// How much a diagnostic matters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Severity {
    /// The document is refused.
    Error,
    /// The document stands, and something about it is worth saying.
    Warning,
}

/// What a read left out: something its derivation reached and did not
/// take part, so the read may answer differently than the document says: fewer
/// rows, or a row under `unless` and another fold than what is left out
/// would give.
/// Never a refusal: a write whose read left something out is applied
/// with the rows its read gave (`design/macros/design-partial-writes.md`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeftOut {
    /// A rule the store holds that did not take part here.
    Rule {
        /// The rule's entity.
        rule: Entity,
        /// What it would have concluded: the `on:` entity it is indexed
        /// under, `on:` and the attribute it derives.
        concludes: Entity,
        /// Why it did not take part, as the store says it.
        reason: String,
        /// Whether it did not take part because it concludes a relation
        /// only the notation lays, which no stored rule may (the store's
        /// `RuleError::Reserved` of such a relation): the store's reason
        /// names that relation by the notation's own name, so a warning
        /// says why in the author's terms and never quotes it.
        laid: bool,
    },
    /// Something else the store says it left out, as it says it: what a
    /// later store reports that this notation does not know yet.
    Other(String),
}

/// Something said about a part of a document: a refusal, or what a rule
/// said about a form without refusing it.
#[derive(Clone, Debug, PartialEq)]
pub struct Diagnostic {
    /// The form it is about, when there is a tree to be about: what the
    /// parser refuses never became one.
    pub form: Option<Syntax>,
    /// What was said.
    pub message: String,
    /// Where the form is in the document: the way to it, or to the
    /// tree it came of when it is not a part of what was written.
    pub path: Path,
    /// Where in the text it is, when whoever said it knew the text.
    pub span: Option<Span>,
    /// The refusal, when this is one.
    pub refusal: Option<Error>,
    /// What a read of the form left out, when this says so: a warning.
    pub left_out: Option<LeftOut>,
    /// The attribute of a command the form sends that no rule reads,
    /// when this says so: a warning, "no rule reads this command".
    pub unread: Option<String>,
}

/// What is said of a send of a command no rule reads.
pub const UNREAD: &str = "no rule reads this command";

/// What the warning on a named effect that no one relation fires says after
/// the name (`check.rs`, `unrevocable`).
pub const UNREVOCABLE: &str =
    "reads no relation it could be found by, so `(retract (effect …))` does not find it";

/// How the warning on an effect that asserts what fires it says so.
pub const REFIRES: &str = "its own write fires it again";

/// How the warning on a rule that asserts one value of a subject and another
/// beside it (`:x` and `:x*` of one entity) says why neither is the last.
pub const UNORDERED: &str = "at once, so neither is written last";

impl Diagnostic {
    /// A refusal of `form`, which is at `path`.
    pub fn refused(form: Option<Syntax>, path: Path, error: Error) -> Self {
        Diagnostic {
            form,
            message: error.to_string(),
            path,
            span: None,
            refusal: Some(error),
            left_out: None,
            unread: None,
        }
    }

    /// A refusal of the text at `span`.
    pub fn misread(span: Span, error: Error) -> Self {
        Diagnostic {
            span: Some(span),
            ..Diagnostic::refused(None, Path::new(), error)
        }
    }

    /// What a read of `form`, at `path`, left out, said as `message`: a
    /// warning, never a refusal.
    pub fn left_out(form: Option<Syntax>, path: Path, left_out: LeftOut, message: String) -> Self {
        Diagnostic {
            form,
            message,
            path,
            span: None,
            refusal: None,
            left_out: Some(left_out),
            unread: None,
        }
    }

    /// A warning about `form`, at `path`: something worth saying about
    /// it that does not refuse it.
    pub fn warned(form: Option<Syntax>, path: Path, message: String) -> Self {
        Diagnostic {
            form,
            message,
            path,
            span: None,
            refusal: None,
            left_out: None,
            unread: None,
        }
    }

    /// The warning that `form`, at `path`, sends `attribute`, a command
    /// no rule reads: it is issued all the same.
    pub fn unread(form: Option<Syntax>, path: Path, attribute: String) -> Self {
        Diagnostic {
            unread: Some(attribute),
            ..Diagnostic::warned(form, path, UNREAD.into())
        }
    }

    /// How much it matters: a refusal is an error, anything else a
    /// warning.
    pub fn severity(&self) -> Severity {
        match self.refusal {
            Some(_) => Severity::Error,
            None => Severity::Warning,
        }
    }

    /// Where in the text it is: where it says, or where `written` says
    /// the node it is about is.
    ///
    /// A path into a part a rule about syntax made, which nothing in the
    /// text is (`{:the :xyz.t/go}` of a command written with its
    /// attribute bare), is placed at the nearest part of it that is
    /// written.
    pub fn place(&self, written: &Written) -> Option<Span> {
        self.span.or_else(|| {
            (1..=self.path.len())
                .rev()
                .find_map(|end| written.span(&self.path[..end]))
        })
    }
}
