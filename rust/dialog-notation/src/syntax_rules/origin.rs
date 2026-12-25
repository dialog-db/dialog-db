//! A row of `:syntax/origin*`: which rule about syntax concluded what
//! of a form. See [`Origin`].

use dialog_corpus::{Entity, Value};

use super::lower::{Conclusion, ORIGIN_CONCLUDED, ORIGIN_KIND, ORIGIN_RULE, READ_ATTRIBUTE};
use crate::{Error, Syntax, data};

/// The relation the origin of a conclusion is given under, written
/// `:syntax/origin*`: to a rule about syntax that reads it during the
/// compile, and to a query where a host holds the rows for it
/// (`Origin::held`). It is under the notation's own namespace, so no
/// write of an app can name it and no rule concludes it.
pub const ORIGIN_ATTRIBUTE: &str = READ_ATTRIBUTE;

/// A row of `:syntax/origin*`: about a form that was compiled, what a
/// rule about syntax concluded and which rule it was,
/// `(?form :syntax/origin* {:concluded ?expansion :rule ?rule :kind
/// ?kind})`.
///
/// A rule cannot conclude it, its entity being of its own form, so the
/// driver gives it beside each conclusion as it evaluates the rules.
/// The same rows are given whichever way the rules are evaluated.
#[derive(Clone, Debug, PartialEq)]
pub struct Origin {
    /// The form the conclusion is about, as it was asked about.
    pub form: Syntax,
    /// The relation the rule concluded by. One relation holds the
    /// origin of every kind of conclusion, so each row says its kind.
    pub kind: Conclusion,
    /// What was concluded: a form, or, for an error or a warning that
    /// says a text, the text as a constant.
    pub concluded: Syntax,
    /// The entity that tells the rule from another (`Rules::told`).
    pub rule: Entity,
}

impl Origin {
    /// What was concluded as the value it was concluded as: the text of
    /// an error or a warning as a text, and a form as the value a form
    /// is kept as ([`Syntax::value`]).
    pub fn value(&self) -> Result<Value, Error> {
        match (&self.concluded, self.kind) {
            (Syntax::Constant(Value::String(text)), Conclusion::Error | Conclusion::Warning) => {
                Ok(Value::String(text.clone()))
            }
            (form, _) => form.value(),
        }
    }

    /// The record the row holds of its form: `concluded` as
    /// [`value`](Self::value) gives it, `rule` the rule's entity, and
    /// `kind` a keyword, `:expansion`.
    pub fn record(&self) -> Result<Value, Error> {
        record(self.kind, self.value()?, &self.rule)
    }
}

/// The record a row of the origin holds: what a rule concluded by
/// `kind`, as the value it was concluded as, and the entity of the rule.
pub(super) fn record(kind: Conclusion, concluded: Value, rule: &Entity) -> Result<Value, Error> {
    let kind = crate::syntax::entity(&format!("{}:", kind.kind()))?;
    data::record([
        (ORIGIN_CONCLUDED, concluded),
        (ORIGIN_RULE, Value::Entity(rule.clone())),
        (ORIGIN_KIND, kind),
    ])
}
