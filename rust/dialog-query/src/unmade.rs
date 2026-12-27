//! What an evaluation left out because no value could be made of it.
//!
//! A value is no larger than one text or composite may be, and nests no
//! deeper than a composite may. What a rule or a query would make past
//! either limit is no value, so the row that would hold it is no row, and
//! the rows beside it are answered as they are. That is a missing row a
//! reader cannot tell from one nothing derives, so the evaluation says it:
//! to the environment ([`LeavesOut`]), with whose premise made the value
//! ([`Maker`]) and which limit it met ([`ValueLimit`]), and never with the
//! value or what it was made of.

use std::collections::BTreeSet;
use std::fmt::{self, Display, Formatter};
use std::sync::Arc;

use dialog_corpus::{Entity, MAX_DEPTH};

use crate::concept::query::growth::MAX_WEIGHT_OF_ONE;

/// The limits one value is held to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ValueLimit {
    /// How large a text or a composite may be.
    Size,
    /// How deeply composites may nest in one another ([`MAX_DEPTH`]).
    Depth,
}

/// What a value past the limit is: "larger than ..." or "nested deeper
/// than ...".
impl Display for ValueLimit {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            ValueLimit::Size => write!(f, "larger than {} MiB", MAX_WEIGHT_OF_ONE >> 20),
            ValueLimit::Depth => write!(f, "nested deeper than {MAX_DEPTH} composites"),
        }
    }
}

/// The limits an evaluation in memory met, each once: a row that would
/// hold a value past one of them was left out.
pub type LimitsMet = BTreeSet<ValueLimit>;

/// Whose premise a step of a plan evaluates.
#[derive(Clone, Debug, Default, PartialEq)]
pub enum Maker {
    /// The query's own, and no rule's.
    #[default]
    Query,
    /// A rule's, by the identities it is held under. Never empty.
    Rule(Arc<[Entity]>),
    /// Nobody's to report: a plan that asks which entities a change
    /// reaches, whose rows are answers of nothing.
    Nobody,
}

impl Maker {
    /// The maker of the premises of the rule held as `rules`, and the
    /// query itself where it is held as none.
    pub fn held_as(rules: impl Into<Arc<[Entity]>>) -> Self {
        let rules = rules.into();
        match rules.is_empty() {
            true => Maker::Query,
            false => Maker::Rule(rules),
        }
    }
}

/// An environment told of the rows an evaluation leaves out because a
/// value they would hold is past a limit.
pub trait LeavesOut {
    /// A row was left out: the rule held as each of `rules`, or the query
    /// itself where there is none, would have made a value past `limit`.
    /// Told once for each such row, so what keeps it keeps it once.
    fn leave_out(&self, rules: &[Entity], limit: ValueLimit);

    /// [`leave_out`](Self::leave_out), of a step `maker` holds.
    fn leave_out_of(&self, maker: &Maker, limit: ValueLimit) {
        match maker {
            Maker::Query => self.leave_out(&[], limit),
            Maker::Rule(rules) => self.leave_out(rules, limit),
            Maker::Nobody => {}
        }
    }
}
