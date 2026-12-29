//! Type predicate — occurrence typing as a premise.
//!
//! `TypeOf` asserts that a term's value inhabits a kind:
//! `?x.text()`, `?x.number()`, `?x.entity()`. Two effects, one
//! declaration:
//!
//! - **Inference**: the predicate's schema carries the kind as its
//!   slot content type, so rule-level inference narrows the
//!   variable — every premise reading `?x` afterwards (including
//!   the scans feeding it) sees the narrowed kind, and a conflict
//!   with another slot's kind is a compile-time error.
//! - **Evaluation**: a row whose value does not inhabit the kind is
//!   a non-match — filtered, never an error, like every scalar
//!   slot.
//!
//! The planned range predicates (`starts-with` over TEXTUAL,
//! numeric comparisons) extend this same shape with a refinement
//! payload.

use std::fmt;
use std::fmt::Display;
use std::ops::Not;

use crate::corpus::{Type as ValueType, Value};
use crate::error::EvaluationError;
use crate::selection::{Match, Selection};
use crate::type_system::Primitive;
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{Binding, Cardinality, Environment, Field, Parameters, Requirement, Schema, Term};
use crate::{Constraint, Negation, Premise, Proposition, try_stream};

/// Cost for evaluating a type predicate (single row lookup + bitmask
/// test).
const TYPE_OF_COST: usize = 1;

/// Type predicate: the value of `of` inhabits the kind `is`.
///
/// Constructed via the [`Term`] sugar — [`Term::text`],
/// [`Term::number`], [`Term::textual`], … — or directly for an
/// arbitrary kind.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TypeOf {
    /// The subject term.
    pub of: Term<Any>,
    /// The kind the subject's value must inhabit.
    pub is: Kind,
}

impl TypeOf {
    /// Create a type predicate over the given term and kind.
    pub fn new(of: Term<Any>, is: Kind) -> Self {
        Self { of, is }
    }

    /// Schema: the subject is a *hard* requirement (the predicate
    /// consumes a bound value; the planner orders it after the
    /// premise binding it), and the slot's content type is the
    /// demanded kind — which is how the narrowing reaches
    /// inference.
    pub fn schema(&self) -> Schema {
        let mut schema = Schema::new();
        schema.insert(
            "of".to_string(),
            Field {
                description: "Term whose value must inhabit the kind".to_string(),
                content_type: Some(self.is.clone()),
                requirement: Requirement::required(),
                cardinality: Cardinality::One,
            },
        );
        schema
    }

    /// Estimate cost. Constant — a row-local bitmask test.
    pub fn estimate(&self, _env: &Environment) -> Option<usize> {
        Some(TYPE_OF_COST)
    }

    /// Returns the named parameters for this constraint.
    pub fn parameters(&self) -> Parameters {
        let mut params = Parameters::new();
        params.insert("of".to_string(), self.of.clone());
        params
    }

    /// Whether the value `row` holds lies within the bounds the kind states,
    /// as the kind reads it. One the kind does not read is of another type,
    /// which a read of a concept's field that declares none may give, and
    /// lies within none. A row holding no value lies outside none.
    pub(crate) fn bounds(&self, row: &Match) -> bool {
        let Ok(Binding::Present(value)) = row.lookup(&self.of) else {
            return true;
        };
        self.is
            .view(value)
            .is_some_and(|read| within(&self.is, &read, || self.is.reads_floats()))
    }

    /// Evaluate: filter rows whose value does not inhabit the kind.
    ///
    /// - `Present(v)`: yield iff `v` inhabits the kind
    ///   ([`inhabits`]) and lies within the bounds it states.
    /// - `Absent`: yield iff the kind explicitly admits `Nothing`
    ///   (a scalar kind matches nothing against a claimed absence).
    /// - Unbound: a planner-contract violation — the schema
    ///   hard-requires the subject — surfaced as an error.
    pub fn evaluate<M: Selection>(self, selection: M) -> impl Selection {
        try_stream! {
            for await candidate in selection {
                let base = candidate?;
                if self.holds(&base)? {
                    yield base;
                }
            }
        }
    }

    /// Whether the value `row` binds is of the kind, and within its bounds:
    /// what [`evaluate`](Self::evaluate) asks of each row.
    pub(crate) fn holds(&self, row: &Match) -> Result<bool, EvaluationError> {
        let kind = &self.is;
        match row.lookup(&self.of) {
            Ok(Binding::Present(value)) => {
                let floats = || {
                    kind.reads_floats() || self.of.kind().is_some_and(|read| read.reads_floats())
                };
                Ok(inhabits(kind, &value) && within(kind, &value, floats))
            }
            Ok(Binding::Absent) => Ok(kind.is_optional()),
            Err(_) => Err(EvaluationError::UnboundVariable {
                variable_name: self.of.name().unwrap_or("of").to_string(),
            }),
        }
    }
}

/// Whether `value` inhabits `kind`: the kind admits it, or it is a number the
/// kind holds, whatever type it is tagged with. Two, `2.0` and `+2` are one
/// number, and which of them a variable holds is a matter of which of its
/// reads ran first, so each is a natural, an integer and a float alike. `4.3`
/// is no natural: a number the kind only reads as another is not in it.
pub(crate) fn inhabits(kind: &Kind, value: &Value) -> bool {
    if !value.data_type().is_number() {
        return kind.admits(value);
    }
    kind.view(value.clone())
        .is_some_and(|read| read.same_number(value))
}

/// Whether `value` lies within the bounds `kind` states, if it states any.
/// `floats` says whether the variable holding it is read as a float, asked
/// only where there are bounds.
fn within(kind: &Kind, value: &Value, floats: impl FnOnce() -> bool) -> bool {
    kind.refinement()
        .and_then(|refinement| refinement.interval.as_ref())
        .is_none_or(|interval| interval.holds(value, floats()))
}

impl Display for TypeOf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "type({}) == {}", self.of, self.is)
    }
}

impl Term<Any> {
    /// Type predicate: this term's value inhabits `kind`.
    pub fn typed_as(self, kind: Kind) -> Premise {
        Premise::Assert(Proposition::Constraint(Constraint::TypeOf(TypeOf::new(
            self, kind,
        ))))
    }

    /// `?x` is a string.
    pub fn text(self) -> Premise {
        self.typed_as(Kind::from(ValueType::String))
    }

    /// `?x` is textual: a string, a symbol, or an entity — the kinds
    /// a lexical prefix can range over.
    pub fn textual(self) -> Premise {
        self.typed_as(Kind::from(Primitive::TEXTUAL))
    }

    /// `?x` is numeric: an unsigned integer, a signed integer, or a
    /// float.
    pub fn number(self) -> Premise {
        self.typed_as(Kind::from(Primitive::NUMERIC))
    }

    /// Read a finite number at full decimal precision.
    pub fn decimal(self) -> Premise {
        self.typed_as(Kind::from(ValueType::Decimal))
    }

    /// `?x` is an entity.
    pub fn entity(self) -> Premise {
        self.typed_as(Kind::from(ValueType::Entity))
    }

    /// `?x` is a symbol (an attribute name).
    pub fn symbol(self) -> Premise {
        self.typed_as(Kind::from(ValueType::Symbol))
    }

    /// `?x` is a boolean.
    pub fn boolean(self) -> Premise {
        self.typed_as(Kind::from(ValueType::Boolean))
    }

    /// `?x` is bytes.
    pub fn bytes(self) -> Premise {
        self.typed_as(Kind::from(ValueType::Bytes))
    }
}

impl From<TypeOf> for Constraint {
    fn from(predicate: TypeOf) -> Self {
        Constraint::TypeOf(predicate)
    }
}

impl Not for TypeOf {
    type Output = Premise;

    fn not(self) -> Self::Output {
        Premise::Unless(Negation::not(Proposition::Constraint(Constraint::TypeOf(
            self,
        ))))
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use futures_util::TryStreamExt;

    /// Present values filter by kind membership.
    #[dialog_common::test]
    async fn it_filters_by_kind() -> Result<(), EvaluationError> {
        let predicate = TypeOf::new(Term::var("x"), Kind::from(ValueType::String));

        let mut row = Match::new();
        row.bind(&Term::var("x"), Value::String("hi".into()))?;
        let results: Vec<Match> = predicate.clone().evaluate(row.seed()).try_collect().await?;
        assert_eq!(results.len(), 1, "a String inhabits text");

        let mut row = Match::new();
        row.bind(&Term::var("x"), Value::UnsignedInt(7))?;
        let results: Vec<Match> = predicate.evaluate(row.seed()).try_collect().await?;
        assert_eq!(results.len(), 0, "a number does not inhabit text");
        Ok(())
    }

    /// An Absent binding matches nothing in a scalar kind.
    #[dialog_common::test]
    async fn it_filters_absent_for_scalar_kinds() -> Result<(), EvaluationError> {
        let predicate = TypeOf::new(Term::var("x"), Kind::from(ValueType::String));
        let mut row = Match::new();
        row.bind_absent(&Term::var("x"))?;
        let results: Vec<Match> = predicate.evaluate(row.seed()).try_collect().await?;
        assert_eq!(results.len(), 0, "Absent matches nothing scalar");
        Ok(())
    }

    /// A number inhabits each type that holds it, however it is tagged: seven
    /// is a natural, an integer and a float whether it is held as `7`, `+7` or
    /// `7.0` (#1081). A number the type would only round inhabits none, nor
    /// does one past the type's range, nor a text.
    #[dialog_common::test]
    async fn it_counts_a_number_in_each_type_that_holds_it() -> Result<(), EvaluationError> {
        let integer = Kind::from(ValueType::SignedInt);
        let bounded = integer
            .clone()
            .with_interval(&Value::UnsignedInt(5), true, true)
            .expect("an integer admits an interval");
        let natural = Kind::from(ValueType::UnsignedInt);
        let float = Kind::from(ValueType::Float);
        let byte = Kind::from(ValueType::U8);
        for (kind, value, inhabits) in [
            (&integer, Value::UnsignedInt(7), true),
            (&integer, Value::SignedInt(-7), true),
            (&bounded, Value::UnsignedInt(7), true),
            (&bounded, Value::SignedInt(7), true),
            (&integer, Value::UnsignedInt(u128::MAX), false),
            (&integer, Value::Float(7.0), true),
            (&integer, Value::Float(7.5), false),
            (&integer, Value::String("7".into()), false),
            (&natural, Value::SignedInt(-7), false),
            (&natural, Value::SignedInt(7), true),
            (&natural, Value::Float(7.0), true),
            (&natural, Value::Float(4.3), false),
            (&float, Value::UnsignedInt(7), true),
            (&float, Value::UnsignedInt((1 << 53) + 1), false),
            (&byte, Value::Float(7.0), true),
            (&byte, Value::Float(4.3), false),
            (&byte, Value::UnsignedInt(300), false),
        ] {
            let mut row = Match::new();
            row.bind(&Term::var("x"), value.clone())?;
            let results: Vec<Match> = TypeOf::new(Term::var("x"), kind.clone())
                .evaluate(row.seed())
                .try_collect()
                .await?;
            assert_eq!(results.len(), usize::from(inhabits), "{value:?} in {kind}");
        }
        Ok(())
    }

    /// An unbound subject is a planner-contract violation.
    #[dialog_common::test]
    async fn it_errors_on_unbound_subject() {
        let predicate = TypeOf::new(Term::var("x"), Kind::from(ValueType::String));
        let results: Result<Vec<Match>, _> =
            predicate.evaluate(Match::new().seed()).try_collect().await;
        assert!(results.is_err(), "unbound subject must error");
    }
}
