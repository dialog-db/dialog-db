//! A row of `:syntax-origin*`: which rule about syntax concluded what
//! of a form. See [`Origin`].

use std::sync::{Arc, OnceLock};

use dialog_corpus::{Entity, Value};

use super::engine::{Gathered, Rules};
use super::lower::{Conclusion, ORIGIN_CONCLUDED, ORIGIN_RULE, READ_ATTRIBUTE};
use crate::{Error, Syntax, data};

/// The relation the origin of a conclusion is given under, written
/// `:syntax-origin*`: to a rule about syntax that reads it during the
/// compile, and to a query where a host holds the rows for it
/// (`Origin::held`). It is under the notation's own namespace, so no
/// write of an app can name it and no rule concludes it.
pub const ORIGIN_ATTRIBUTE: &str = READ_ATTRIBUTE;

/// A row of `:syntax-origin*`: about a form that was compiled, what a
/// rule about syntax concluded and which rule it was,
/// `(?form :syntax-origin* {:concluded ?expansion :rule ?rule})`. By
/// which relation it was concluded is said by that relation, which is
/// given beside the row: `(?form :syntax-expansion* ?expansion)`.
///
/// A rule cannot conclude it, its entity being of its own form, so the
/// driver gives it beside each conclusion as it evaluates the rules.
/// The same rows are given whichever way the rules are evaluated.
#[derive(Clone, Debug, PartialEq)]
pub struct Origin {
    /// The form the conclusion is about, as it was asked about.
    pub form: Syntax,
    /// The relation the rule concluded by. It is no part of the record:
    /// a form one rule concludes by two relations is one row there, and
    /// two here.
    pub relation: Conclusion,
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
        match (&self.concluded, self.relation) {
            (Syntax::Constant(Value::String(text)), Conclusion::Error | Conclusion::Warning) => {
                Ok(Value::String(text.clone()))
            }
            (form, _) => form.value(),
        }
    }

    /// The record the row holds of its form: `concluded` as
    /// [`value`](Self::value) gives it, and `rule` the rule's entity.
    pub fn record(&self) -> Result<Value, Error> {
        record(self.value()?, &self.rule)
    }
}

/// The record a row of the origin holds: what a rule concluded, as the
/// value it was concluded as, and the entity of the rule.
pub(super) fn record(concluded: Value, rule: &Entity) -> Result<Value, Error> {
    data::record([
        (ORIGIN_CONCLUDED, concluded),
        (ORIGIN_RULE, Value::Entity(rule.clone())),
    ])
}

/// The rows of the origin of one compile, each rule named by its entity
/// only once they are read: telling the rules apart is a second compile of
/// them all, and most compiles are read by nobody.
#[derive(Clone, Debug, Default)]
pub(crate) struct Origins(Option<Arc<Reached>>);

/// What the rules of a compile concluded, and the rules.
#[derive(Debug)]
struct Reached {
    rules: Arc<Rules>,
    gathered: Gathered,
    rows: OnceLock<Vec<Origin>>,
}

impl Origins {
    /// The rows of what `rules` concluded.
    pub(super) fn of(rules: impl Into<Arc<Rules>>, gathered: Gathered) -> Origins {
        Origins(Some(Arc::new(Reached {
            rules: rules.into(),
            gathered,
            rows: OnceLock::new(),
        })))
    }

    /// The rows, named the first time they are asked for.
    pub(crate) fn rows(&self) -> &[Origin] {
        self.0.as_ref().map_or(&[], |reached| {
            reached
                .rows
                .get_or_init(|| reached.rules.origins(&reached.gathered))
        })
    }
}
