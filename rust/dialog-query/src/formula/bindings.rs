//! Bindings for reading and writing values during formula evaluation
//!
//! The `Bindings` type provides a controlled interface for formulas
//! to read input values and write output values during evaluation. It maintains
//! a mapping between formula parameter names and their corresponding terms in
//! the evaluation context.

use crate::corpus::CorpusTypeError;
use crate::error::EvaluationError;
use crate::formula::query::FormulaQuery;
use crate::selection::{Binding, Match};
use crate::term::Term;
use crate::type_system::Type as Kind;
use crate::{Parameters, Value};

use std::sync::Arc;

/// Parameter-to-value bindings for formula evaluation.
///
/// Provides a mapping layer between formula parameter names and
/// the actual terms used in the evaluation context.
#[derive(Debug, Clone)]
pub struct Bindings {
    /// The current match containing variable bindings.
    pub source: Match,

    /// Mapping from parameter names to query terms.
    pub terms: Parameters,

    /// The formula application these bindings belong to (kept for identity only)
    pub formula: Arc<FormulaQuery>,

    /// Variables the formula's outputs are written into that the rule
    /// reads through a sized float, each with its type: a value made into
    /// one is read through the type before it is compared with the value
    /// the row holds. Set for a formula under `unless` alone
    /// ([`crate::planner::Header::viewed`]).
    pub viewed: Option<Arc<Vec<(String, Kind)>>>,
}

impl Bindings {
    /// Create new bindings for formula evaluation
    pub fn new(formula: Arc<FormulaQuery>, source: impl Into<Match>, terms: Parameters) -> Self {
        Self {
            source: source.into(),
            terms,
            formula,
            viewed: None,
        }
    }

    /// These bindings, each output written into a variable of `viewed`
    /// read through its type ([`Self::viewed`](Bindings)).
    pub(crate) fn viewed(mut self, viewed: Option<Arc<Vec<(String, Kind)>>>) -> Self {
        self.viewed = viewed;
        self
    }

    /// Read a typed value from the bindings using a parameter name
    pub fn read<T: TryFrom<Value, Error = CorpusTypeError>>(
        &mut self,
        key: &str,
    ) -> Result<T, EvaluationError> {
        Ok(T::try_from(self.resolve(key)?)?)
    }

    /// Resolve a parameter to its [`Value`].
    ///
    /// Returns [`EvaluationError::UnboundFormulaVariable`] if the
    /// parameter is not bound. An [`EvaluationError::Absent`]
    /// propagates if the binding exists but is
    /// [`Binding::Absent`](crate::Binding::Absent): formulas
    /// don't tolerate absent inputs by default; consumers that
    /// want to handle absence should pattern-match on
    /// [`Binding`](crate::Binding) via the source match directly.
    pub fn resolve(&mut self, key: &str) -> Result<Value, EvaluationError> {
        let param = self
            .terms
            .get(key)
            .ok_or_else(|| EvaluationError::MissingParameter {
                parameter: key.into(),
            })?;

        let binding =
            self.source
                .lookup(param)
                .map_err(|_| EvaluationError::UnboundFormulaVariable {
                    term: Box::new(param.clone()),
                    parameter: key.into(),
                })?;
        binding.content()
    }

    /// Get an immutable reference to the source match
    pub fn source(&self) -> &Match {
        &self.source
    }

    /// Get an immutable reference to the terms mapping
    pub fn terms(&self) -> &Parameters {
        &self.terms
    }

    /// Write a value to the bindings
    ///
    /// Binds the value to the parameter's term in the match.
    /// Fails if the parameter key is not in the terms mapping
    /// or if the assignment conflicts with an existing value.
    pub fn write(&mut self, key: &str, value: &Value) -> Result<(), EvaluationError> {
        let param = self
            .terms
            .get(key)
            .ok_or_else(|| EvaluationError::MissingParameter {
                parameter: key.into(),
            })?;

        // For constant parameters, verify the computed value matches the constant.
        // Match::bind treats constants as no-ops, so we must check here.
        if let Term::Constant(expected) = param {
            if !expected.same_number(value) {
                return Err(EvaluationError::Conflict {
                    parameter: key.into(),
                    actual: Box::new(Term::Constant(value.clone())),
                    expected: Box::new(param.clone()),
                });
            }
            return Ok(());
        }

        // A value made into a variable the rule reads through a sized
        // float is read through it, under `unless` as the same formula
        // outside it binds it through an equality of the type.
        let read = self.viewed.as_ref().and_then(|viewed| {
            let name = param.name()?;
            let (_, kind) = viewed.iter().find(|(viewed, _)| viewed == name)?;
            kind.view(value.clone())
        });
        let value = read.as_ref().unwrap_or(value);
        // A number the row holds already is compared with the value made
        // as a number written out is, one number by `Value::same_number`:
        // a value a formula makes is no stored value a type reads, so it
        // is not read through the lens of the held number's type (the
        // natural `5` would take `5.5` so), and a formula that must hold
        // and the same formula under `unless` ask one question of it.
        // Only a number made is asked of: a lookup copies the held value.
        if value.data_type().is_number()
            && let Ok(Binding::Present(held)) = self.source.lookup(param)
            && held.data_type().is_number()
            && !held.same_number(value)
        {
            return Err(EvaluationError::Conflict {
                parameter: key.into(),
                actual: Box::new(param.clone()),
                expected: Box::new(Term::Constant(value.clone())),
            });
        }

        self.source
            .bind(param, value.clone())
            .map_err(|_| EvaluationError::Conflict {
                parameter: key.into(),
                actual: Box::new(param.clone()),
                expected: Box::new(Term::Constant(value.clone())),
            })?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::formula::math;
    use crate::formula::query::FormulaQuery;
    use crate::{Query, Term};

    fn test_formula() -> FormulaQuery {
        FormulaQuery::Sum(Query::<math::Sum> {
            of: Term::var("_unused_of"),
            with: Term::var("_unused_with"),
            is: Term::var("_unused_is"),
        })
    }

    #[dialog_common::test]
    fn it_reads_bound_values() {
        let mut terms = Parameters::new();
        terms.insert("value".to_string(), Term::var("test"));

        let mut source = Match::new();
        source
            .bind(&Term::var("test"), 42u32.into())
            .expect("Failed to create test match");

        let formula = test_formula();
        let mut bindings = Bindings::new(Arc::new(formula), source, terms);

        let value = bindings.read::<u32>("value").expect("Failed to read value");
        assert_eq!(value, 42);
    }

    /// A formula's output checked against a constant agrees when it is
    /// that number in another type, and conflicts when it is another
    /// number.
    #[dialog_common::test]
    fn it_writes_an_output_equal_to_its_constant_by_number_value() {
        let mut terms = Parameters::new();
        terms.insert("is".to_string(), Term::Constant(Value::UnsignedInt(6)));
        let formula = test_formula();
        let mut bindings = Bindings::new(Arc::new(formula), Match::new(), terms);
        assert!(bindings.write("is", &Value::Float(6.0)).is_ok(), "6.0 is 6");
        assert!(
            bindings.write("is", &Value::UnsignedInt(6)).is_ok(),
            "6 is 6"
        );
        assert!(matches!(
            bindings.write("is", &Value::Float(6.5)),
            Err(EvaluationError::Conflict { .. })
        ));
    }

    #[dialog_common::test]
    fn it_errors_on_missing_parameter() {
        let terms = Parameters::new();
        let source = Match::new();
        let formula = test_formula();
        let mut bindings = Bindings::new(Arc::new(formula), source, terms);

        let result = bindings.read::<u32>("missing");
        assert!(matches!(
            result,
            Err(EvaluationError::MissingParameter { .. })
        ));
    }

    #[dialog_common::test]
    fn it_errors_on_unbound_variable() {
        let mut terms = Parameters::new();
        terms.insert("value".to_string(), Term::var("unbound"));

        let source = Match::new();
        let formula = test_formula();
        let mut bindings = Bindings::new(Arc::new(formula), source, terms);

        let result = bindings.read::<u32>("value");
        assert!(matches!(
            result,
            Err(EvaluationError::UnboundFormulaVariable { .. })
        ));
    }

    #[dialog_common::test]
    fn it_rejects_conflicting_assignment() {
        let mut input = Match::new();
        input
            .bind(&Term::var("test"), 42u32.into())
            .expect("bind should succeed");

        let result = input.bind(&Term::var("test"), Value::UnsignedInt(100));
        assert!(
            result.is_err(),
            "Match.bind() should reject conflicting value assignment"
        );
    }

    #[dialog_common::test]
    fn it_rejects_conflicting_write_value() {
        let mut terms = Parameters::new();
        terms.insert("value".to_string(), Term::var("test"));

        let mut source = Match::new();
        source
            .bind(&Term::var("test"), 42u32.into())
            .expect("Failed to create test match");

        let formula = test_formula();
        let mut bindings = Bindings::new(Arc::new(formula), source, terms);

        let value = bindings.read::<u32>("value").expect("Failed to read value");
        assert_eq!(value, 42);

        let conflicting_value = Value::UnsignedInt(100);
        let result = bindings.write("value", &conflicting_value);

        assert!(
            result.is_err(),
            "Bindings.write() should reject conflicting value"
        );

        let unchanged_value = bindings
            .read::<u32>("value")
            .expect("Failed to read value after conflict");
        assert_eq!(unchanged_value, 42);
    }

    #[dialog_common::test]
    fn it_accepts_matching_constant_write() {
        let mut terms = Parameters::new();
        terms.insert("value".to_string(), Term::from(42u32).into());

        let source = Match::new();
        let formula = test_formula();
        let mut bindings = Bindings::new(Arc::new(formula), source, terms);

        let result = bindings.write("value", &Value::UnsignedInt(42));
        assert!(
            result.is_ok(),
            "Writing a value that matches the constant should succeed"
        );
    }

    #[dialog_common::test]
    fn it_rejects_mismatched_constant_write() {
        let mut terms = Parameters::new();
        terms.insert("value".to_string(), Term::from(99u32).into());

        let source = Match::new();
        let formula = test_formula();
        let mut bindings = Bindings::new(Arc::new(formula), source, terms);

        let result = bindings.write("value", &Value::UnsignedInt(8));
        assert!(
            result.is_err(),
            "Writing a value that conflicts with the constant should fail"
        );
        assert!(
            matches!(result.unwrap_err(), EvaluationError::Conflict { .. }),
            "Should be a Conflict error"
        );
    }
}
