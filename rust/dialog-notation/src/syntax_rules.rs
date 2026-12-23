//! Rules about syntax evaluated by the rule engine.
//!
//! A rule about syntax is a `deduce` over facts of a form. An author
//! reads the form by a pattern, `(?f :syntax/form `pattern)`, and
//! concludes, about the form `?f`, either
//!
//! - its results, each a core form given by a template:
//!   `:syntax/claim*`, `:syntax/induction*` and `:syntax/deduction*`,
//!   reached through whatever relations of the author's own; an error,
//!   `:syntax/error*`, which refuses the form, or a warning,
//!   `:syntax/warning*`; or
//! - one expansion, `:syntax/expansion`: a form compiled in its place,
//!   which a rule may take again.
//!
//! [`lower`] makes each such rule the ordinary rules it is, over the
//! facts a form is kept as. [`Rules`] holds the rules of one text,
//! checked and compiled as any rule is, and expands forms by them:
//!
//! 1. The forms of a text are held as facts in memory, nothing
//!    committed.
//! 2. The engine is asked one query a relation of the notation's own,
//!    over every form at once. The query ends: no rule in it makes a
//!    form that the same query reads.
//! 3. The answers are read back into forms. A form's expansion is a
//!    form the rules are asked about in the next round.
//!
//! The loop of rounds is here, outside the engine, and so are its
//! bounds: how many expansions one written form may take
//! ([`STEPS`](crate::phase::expand::STEPS)), and how large it may grow,
//! the bounds today's expander holds a form to, refused with its errors.
//!
//! Two rules that conclude different expansions of one form, or
//! different results by one relation, are refused naming both: which of
//! them stands is their authors' to say. A form its rules conclude both
//! an expansion and a result of is refused too.
//!
//! This runs beside today's expander ([`crate::phase::expand`]) and
//! changes nothing of it. What the rules here give is a core form or a
//! form of Dialog's own spelling, which the compiler takes as it does a
//! form a document writes.

pub mod formula;
pub mod lower;

pub use crate::select::empty_set;
pub use lower::{CLAIMS, Conclusion, Lowered, Way, lower, lower_by};

#[cfg(feature = "repository")]
mod engine;

#[cfg(feature = "repository")]
pub use engine::{Answers, Expanded, Held, Outcome, Rules};
