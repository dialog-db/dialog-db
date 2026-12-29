//! Constraint system for query variables
//!
//! Constraints express relationships between terms that must be satisfied during
//! query evaluation. Unlike applications which query the knowledge base, constraints
//! operate on variable bindings to filter, infer, or validate values.

pub mod coalesce;
pub mod compare;
pub mod equality;
pub mod partition;
pub mod starts_with;
pub mod type_of;

use std::fmt;

pub use coalesce::Coalesce;
pub use compare::{AtLeast, AtMost, GreaterThan, LessThan};
pub use equality::Equality;
pub use partition::Partition;
pub use starts_with::StartsWith;
pub use type_of::TypeOf;

use crate::pattern::Pattern;
use crate::selection::{Match, Selection};
use crate::types::Any;
use crate::unmade::ValueLimit;
use crate::{Environment, Parameters, Schema, Term};
use auto_enums::auto_enum;
use dialog_common::ConditionalSend;
use std::fmt::Display;

/// Constraint enum representing different types of constraints between terms.
///
/// Constraints express relationships that variables must satisfy. They support
/// bidirectional inference when possible, meaning if one term is bound, the other
/// can often be inferred from the constraint.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "assert", content = "where")]
pub enum Constraint {
    /// Equality constraint between two terms.
    #[serde(rename = "==")]
    Equality(Equality),
    /// Coalesce constraint: bind `is` from `source` when Present,
    /// else from `fallback`. Set-widening unwrap.
    #[serde(rename = "coalesce")]
    Coalesce(Coalesce),
    /// Type predicate — the subject's value inhabits a kind
    /// (`?x.text()`, `?x.number()`). Occurrence typing as a premise.
    #[serde(rename = "type")]
    TypeOf(TypeOf),
    /// Prefix predicate — the subject's lexical form begins with a
    /// string prefix, over the TEXTUAL kinds.
    #[serde(rename = "starts-with")]
    StartsWith(StartsWith),
    /// Range predicate — strictly less than, over the COMPARABLE
    /// kinds.
    #[serde(rename = "<")]
    LessThan(LessThan),
    /// Range predicate — less than or equal, over the COMPARABLE
    /// kinds.
    #[serde(rename = "<=")]
    AtMost(AtMost),
    /// Range predicate — strictly greater than, over the COMPARABLE
    /// kinds.
    #[serde(rename = ">")]
    GreaterThan(GreaterThan),
    /// Range predicate — greater than or equal, over the COMPARABLE
    /// kinds.
    #[serde(rename = ">=")]
    AtLeast(AtLeast),
    /// A list or a set parted by a pattern into the members that fit
    /// it and the others.
    #[serde(rename = "collection/partition")]
    Partition(Partition),
}

impl Constraint {
    /// The name each constraint is asserted by, as its premise writes it.
    pub(crate) const NAMES: [&'static str; 9] = [
        "==",
        "coalesce",
        "type",
        "starts-with",
        "<",
        "<=",
        ">",
        ">=",
        "collection/partition",
    ];

    /// The name this constraint is asserted by, one of [`NAMES`](Self::NAMES).
    pub(crate) fn name(&self) -> &'static str {
        match self {
            Constraint::Equality(_) => "==",
            Constraint::Coalesce(_) => "coalesce",
            Constraint::TypeOf(_) => "type",
            Constraint::StartsWith(_) => "starts-with",
            Constraint::LessThan(_) => "<",
            Constraint::AtMost(_) => "<=",
            Constraint::GreaterThan(_) => ">",
            Constraint::AtLeast(_) => ">=",
            Constraint::Partition(_) => "collection/partition",
        }
    }

    /// Returns the schema for this constraint.
    pub fn schema(&self) -> Schema {
        match self {
            Constraint::Equality(c) => c.schema(),
            Constraint::Coalesce(c) => c.schema(),
            Constraint::TypeOf(c) => c.schema(),
            Constraint::StartsWith(c) => c.schema(),
            Constraint::LessThan(c) => c.schema(),
            Constraint::AtMost(c) => c.schema(),
            Constraint::GreaterThan(c) => c.schema(),
            Constraint::AtLeast(c) => c.schema(),
            Constraint::Partition(c) => c.schema(),
        }
    }

    /// The first slot this constraint needs a value of that holds a blank,
    /// `?a > _`: a blank binds nothing, so evaluating it would fail for every
    /// row. A `coalesce` with a blank fallback is not among them: where its
    /// source has no value it filters the row.
    pub(crate) fn blank_input(&self) -> Option<&'static str> {
        let blank = |term: &Term<Any>| matches!(term, Term::Variable { name: None, .. });
        let sides = |of: &Term<Any>, with: &Term<Any>| {
            blank(of)
                .then_some("of")
                .or_else(|| blank(with).then_some("with"))
        };
        match self {
            // One side gives the other its value, so a blank in one is no
            // fault. A side that holds one at any depth is a value in no row.
            Constraint::Equality(c) => (c.this.has_blank() && c.is.has_blank()).then_some("this"),
            Constraint::Coalesce(c) => blank(&c.source).then_some("source"),
            Constraint::TypeOf(c) => blank(&c.of).then_some("of"),
            Constraint::Partition(c) => blank(c.of()).then_some("of"),
            Constraint::StartsWith(c) => blank(&c.of)
                .then_some("of")
                .or_else(|| blank(&Term::from(&c.prefix)).then_some("prefix")),
            Constraint::LessThan(c) => sides(&c.of, &c.with),
            Constraint::AtMost(c) => sides(&c.of, &c.with),
            Constraint::GreaterThan(c) => sides(&c.of, &c.with),
            Constraint::AtLeast(c) => sides(&c.of, &c.with),
        }
    }

    /// Estimates the cost of evaluating this constraint given the current environment.
    pub fn estimate(&self, env: &Environment) -> Option<usize> {
        match self {
            Constraint::Equality(c) => c.estimate(env),
            Constraint::Coalesce(c) => c.estimate(env),
            Constraint::TypeOf(c) => c.estimate(env),
            Constraint::StartsWith(c) => c.estimate(env),
            Constraint::LessThan(c) => c.estimate(env),
            Constraint::AtMost(c) => c.estimate(env),
            Constraint::GreaterThan(c) => c.estimate(env),
            Constraint::AtLeast(c) => c.estimate(env),
            Constraint::Partition(c) => c.estimate(env),
        }
    }

    /// Returns the parameters for this constraint.
    pub fn parameters(&self) -> Parameters {
        match self {
            Constraint::Equality(c) => c.parameters(),
            Constraint::Coalesce(c) => c.parameters(),
            Constraint::TypeOf(c) => c.parameters(),
            Constraint::StartsWith(c) => c.parameters(),
            Constraint::LessThan(c) => c.parameters(),
            Constraint::AtMost(c) => c.parameters(),
            Constraint::GreaterThan(c) => c.parameters(),
            Constraint::AtLeast(c) => c.parameters(),
            Constraint::Partition(c) => c.parameters(),
        }
    }

    /// This constraint over `terms` instead of its own slots: a slot
    /// `terms` does not name keeps its current term.
    pub fn with_parameters(&self, terms: &Parameters) -> Self {
        let current = self.parameters();
        let slot = |name: &str| -> Term<Any> {
            terms
                .get(name)
                .or_else(|| current.get(name))
                .cloned()
                .unwrap_or_else(Term::blank)
        };
        match self {
            Constraint::Equality(equality) => {
                // A side may be a map or a list of terms, which
                // no single term stands for.
                let side = |name: &str| {
                    terms
                        .pattern(name)
                        .or_else(|| current.pattern(name))
                        .unwrap_or_else(|| Pattern::Term(Term::blank()))
                };
                Constraint::Equality(equality.with_sides(side("this"), side("is")))
            }
            Constraint::Coalesce(_) => {
                Constraint::Coalesce(Coalesce::new(slot("source"), slot("fallback"), slot("is")))
            }
            Constraint::TypeOf(c) => Constraint::TypeOf(TypeOf::new(slot("of"), c.is.clone())),
            Constraint::StartsWith(_) => {
                let prefix = match slot("prefix") {
                    Term::Constant(value) => Term::<String>::Constant(value),
                    Term::Variable {
                        name: Some(name), ..
                    } => Term::<String>::var(name),
                    Term::Variable { name: None, .. } => Term::<String>::blank(),
                };
                Constraint::StartsWith(StartsWith::new(slot("of"), prefix))
            }
            Constraint::LessThan(_) => {
                Constraint::LessThan(LessThan::new(slot("of"), slot("with")))
            }
            Constraint::AtMost(_) => Constraint::AtMost(AtMost::new(slot("of"), slot("with"))),
            Constraint::GreaterThan(_) => {
                Constraint::GreaterThan(GreaterThan::new(slot("of"), slot("with")))
            }
            Constraint::AtLeast(_) => Constraint::AtLeast(AtLeast::new(slot("of"), slot("with"))),
            Constraint::Partition(c) => {
                Constraint::Partition(c.over(slot("of"), slot("match"), slot("rest")))
            }
        }
    }

    /// Evaluates the constraint against the current selection of matches.
    pub fn evaluate<M: Selection>(self, selection: M) -> impl Selection {
        self.evaluate_telling(selection, |_, _| {})
    }

    /// [`evaluate`](Self::evaluate), telling `outgrown` of each row left
    /// out because a value it would hold is past a limit.
    #[auto_enum(futures03::Stream)]
    pub(crate) fn evaluate_telling<M: Selection>(
        self,
        selection: M,
        outgrown: impl Fn(ValueLimit, &Match) + ConditionalSend,
    ) -> impl Selection {
        match self {
            Constraint::Equality(c) => c.evaluate_telling(selection, outgrown),
            Constraint::Coalesce(c) => c.evaluate(selection),
            Constraint::TypeOf(c) => c.evaluate(selection),
            Constraint::StartsWith(c) => c.evaluate(selection),
            Constraint::LessThan(c) => c.evaluate(selection),
            Constraint::AtMost(c) => c.evaluate(selection),
            Constraint::GreaterThan(c) => c.evaluate(selection),
            Constraint::AtLeast(c) => c.evaluate(selection),
            Constraint::Partition(c) => c.evaluate(selection),
        }
    }
}

impl Display for Constraint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Constraint::Equality(c) => Display::fmt(c, f),
            Constraint::Coalesce(c) => Display::fmt(c, f),
            Constraint::TypeOf(c) => Display::fmt(c, f),
            Constraint::StartsWith(c) => Display::fmt(c, f),
            Constraint::LessThan(c) => Display::fmt(c, f),
            Constraint::AtMost(c) => Display::fmt(c, f),
            Constraint::GreaterThan(c) => Display::fmt(c, f),
            Constraint::AtLeast(c) => Display::fmt(c, f),
            Constraint::Partition(c) => Display::fmt(c, f),
        }
    }
}

impl From<Equality> for Constraint {
    fn from(constraint: Equality) -> Self {
        Constraint::Equality(constraint)
    }
}

impl From<Coalesce> for Constraint {
    fn from(constraint: Coalesce) -> Self {
        Constraint::Coalesce(constraint)
    }
}

impl From<Partition> for Constraint {
    fn from(constraint: Partition) -> Self {
        Constraint::Partition(constraint)
    }
}
