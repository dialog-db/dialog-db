//! Decimal operations keep the precision of each operand independent.
//! A rounded operation records its mode and scale as constant parameters,
//! so both participate in rule identity and survive planning.

use super::{Bindings, Cells, FormulaCache, FormulaQuery};
use crate::corpus::Type as ValueType;
use crate::error::{AnalysisError, EvaluationError, TypeError};
use crate::rule::TypeEnv;
use crate::type_system::decimal::{Decimal, Expression, Operand};
use crate::type_system::{Primitive, Type};
use crate::{Match, Parameters, Term, Value};
use dialog_number::{DecimalError, Rounding};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::LazyLock;

#[derive(Clone, Copy, Debug)]
enum Operation {
    Sum,
    Difference,
    Product,
    Quotient,
}

impl Operation {
    fn rhs(self) -> &'static str {
        match self {
            Self::Sum => "with",
            Self::Difference => "subtract",
            Self::Product => "times",
            Self::Quotient => "by",
        }
    }

    fn cells(self) -> Cells {
        Cells::define(|builder| {
            for slot in ["of", self.rhs()] {
                builder
                    .cell(slot, Some(Type::from(Primitive::NUMBERS)))
                    .required();
            }
            builder
                .cell("is", Some(Type::from(ValueType::Decimal)))
                .output(5);
            builder.cell("round", Some(Type::from(ValueType::String)));
            builder.cell("places", Some(Type::from(ValueType::UnsignedInt)));
        })
    }

    fn resolve(self, bindings: &mut Bindings) -> Result<Vec<Match>, EvaluationError> {
        let (Some(a), Some(b)) = (
            bindings.resolve("of")?.number(),
            bindings.resolve(self.rhs())?.number(),
        ) else {
            return Ok(Vec::new());
        };
        // An operand no decimal read sees, a non-finite number or a peer's
        // past the place limit, gives this row no result (#1159).
        if [&a, &b]
            .iter()
            .any(|n| n.decimal_scale().is_none() || n.exceeds_decimal_places())
        {
            return Ok(Vec::new());
        }
        let policy = policy(bindings.terms()).map_err(|_| DecimalError::Syntax)?;
        let result = match (self, policy) {
            (Self::Quotient, (Some(n), Some(mode))) => a.decimal_divide_rounded(&b, n, mode),
            (Self::Quotient, (None, None)) => a.decimal_divide(&b),
            (Self::Quotient, _) => Err(DecimalError::Syntax),
            (op, _) => match op {
                Self::Sum => a.decimal_add(&b),
                Self::Difference => a.decimal_subtract(&b),
                Self::Product => a.decimal_multiply(&b),
                Self::Quotient => unreachable!(),
            }
            .and_then(|exact| match policy {
                // The exact result may pass the place limit when the
                // rounded one does not.
                (Some(n), Some(mode)) => exact.decimal_round_result(n, mode),
                (None, None) => Ok(exact),
                _ => Err(DecimalError::Syntax),
            }),
        };
        // No quotient, or one past the arithmetic work limit (operands far
        // apart in magnitude): this row has no result, and the query's
        // other rows still answer.
        if matches!(
            result,
            Err(DecimalError::DivisionByZero | DecimalError::Limit)
        ) {
            return Ok(Vec::new());
        }
        bindings.write("is", &Value::decimal(result?)?)?;
        Ok(vec![bindings.source.clone()])
    }
}

fn policy(terms: &Parameters) -> Result<(Option<u32>, Option<Rounding>), TypeError> {
    let places = match terms.get("places") {
        None => None,
        Some(Term::Constant(Value::UnsignedInt(n))) if *n <= u32::MAX as u128 => Some(*n as u32),
        _ => {
            return Err(TypeError::Decimal(
                "places must be a constant natural fitting u32".into(),
            ));
        }
    };
    let mode = match terms.get("round") {
        None if places.is_none() => None,
        Some(Term::Constant(Value::String(mode))) => Some(match mode.as_str() {
            "nearest" => Rounding::Nearest,
            "floor" => Rounding::Floor,
            "truncate" => Rounding::Truncate,
            _ => return Err(TypeError::Decimal(format!("unknown rounding mode {mode}"))),
        }),
        _ => {
            return Err(TypeError::Decimal(
                "round must specify nearest, floor or truncate".into(),
            ));
        }
    };
    Ok((places, mode))
}

macro_rules! calculation {
    ($name:ident, $op:ident) => {
        #[doc = concat!("The parameters of the decimal ", stringify!($op), " formula.")]
        #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
        #[serde(try_from = "Parameters", into = "Parameters")]
        pub struct $name(Parameters);

        impl $name {
            pub(super) fn cells() -> &'static Cells {
                static CELLS: LazyLock<Cells> = LazyLock::new(|| Operation::$op.cells());
                &CELLS
            }

            pub(super) fn cost() -> usize {
                5
            }

            /// Validate the shape and constant policy of this formula.
            pub fn apply(terms: Parameters) -> Result<Self, TypeError> {
                if terms.has_shapes() || terms.keys().any(|k| Self::cells().get(k).is_none()) {
                    return Err(TypeError::Decimal("unexpected decimal argument".into()));
                }
                policy(&terms)?;
                Ok(Self(Self::cells().conform(terms)?))
            }

            pub(super) fn resolve(bindings: &mut Bindings) -> Result<Vec<Match>, EvaluationError> {
                Operation::$op.resolve(bindings)
            }

            pub(super) fn resolve_with(
                bindings: &mut Bindings,
                _: &FormulaCache,
            ) -> Result<Vec<Match>, EvaluationError> {
                Self::resolve(bindings)
            }
        }

        impl TryFrom<Parameters> for $name {
            type Error = TypeError;
            fn try_from(terms: Parameters) -> Result<Self, Self::Error> {
                Self::apply(terms)
            }
        }

        impl From<$name> for Parameters {
            fn from(query: $name) -> Self {
                query.0
            }
        }
    };
}

calculation!(Sum, Sum);
calculation!(Difference, Difference);
calculation!(Product, Product);
calculation!(Quotient, Quotient);

/// A decimal declaration, including the unscaled type.
pub(crate) fn declaration(kind: &Type) -> Option<Decimal> {
    if let Some(places) = kind.refinement().and_then(|r| {
        r.views.iter().find_map(|view| match view {
            ValueType::DecimalPlaces(n) => Some(n),
            _ => None,
        })
    }) {
        return Some(Decimal::Places(places));
    }
    (kind.primitive_part().required().as_singleton() == Some(ValueType::Decimal))
        .then_some(Decimal::Finite)
}

/// Precision established by a declaration, before the operation runs.
pub(crate) fn bound(kind: &Type) -> Decimal {
    if let Some(decimal) = declaration(kind) {
        return decimal;
    }
    if kind.refinement().is_some_and(|r| {
        r.views
            .iter()
            .any(|v| matches!(v.storage(), ValueType::SignedInt | ValueType::UnsignedInt))
    }) {
        return Decimal::Places(0);
    }
    let integers =
        Primitive::from(ValueType::SignedInt).union(Primitive::from(ValueType::UnsignedInt));
    if integers.includes(kind.primitive_part().required()) {
        Decimal::Places(0)
    } else {
        Decimal::Finite
    }
}

/// Whether a variable of `types` is declared a decimal: asked once for all the
/// formulas of a rule.
pub(crate) fn declares(types: &TypeEnv) -> bool {
    types.iter().any(|(_, kind)| declaration(kind).is_some())
}

impl FormulaQuery {
    /// Resolve the producer's precision once, independently of its callers.
    /// `declares` is whether `types` holds a declaration at all
    /// ([`declares`]).
    pub(crate) fn check_decimal(
        &mut self,
        types: &TypeEnv,
        declares: bool,
        head: &[(String, Type)],
        scales: &mut BTreeMap<String, u32>,
    ) -> Result<bool, AnalysisError> {
        let (op, params) = match self {
            Self::DecimalSum(q) => (Operation::Sum, &mut q.0),
            Self::DecimalDifference(q) => (Operation::Difference, &mut q.0),
            Self::DecimalProduct(q) => (Operation::Product, &mut q.0),
            Self::DecimalQuotient(q) => (Operation::Quotient, &mut q.0),
            Self::Sum(_) | Self::Difference(_) | Self::Product(_) | Self::Quotient(_) => {
                if !declares && !head.iter().any(|(_, kind)| declaration(kind).is_some()) {
                    return Ok(false);
                }
                let parameters = self.parameters();
                let result = parameters.get("is").and_then(Term::name);
                if head.iter().any(|(name, kind)| {
                    Some(name.as_str()) == result && declaration(kind).is_some()
                }) || parameters
                    .iter()
                    .filter_map(|(_, term)| term.name())
                    .filter_map(|name| types.get(name))
                    .any(|kind| declaration(kind).is_some())
                {
                    return Err(AnalysisError::Inference {
                        reason: format!(
                            "{} uses machine arithmetic. Use decimal/{} for decimal operands or results",
                            self.name(),
                            self.name().trim_start_matches("math/")
                        ),
                    });
                }
                return Ok(false);
            }
            _ => return Ok(false),
        };
        let fail = |reason: String| AnalysisError::Inference { reason };
        let output = params.get("is").and_then(Term::name);
        let destination = head
            .iter()
            .find(|(name, _)| Some(name.as_str()) == output)
            .map(|(_, kind)| bound(kind))
            .unwrap_or(Decimal::Finite);
        let (places, mode) = policy(params).map_err(|e| fail(e.to_string()))?;
        let target = places.map(Decimal::Places).unwrap_or(destination);
        if let (Decimal::Places(requested), Decimal::Places(allowed)) = (target, destination)
            && requested > allowed
        {
            return Err(fail(format!(
                "rounded result has {requested} places, destination allows {allowed}"
            )));
        }
        let operand = |slot| match params.get(slot) {
            Some(Term::Constant(value)) => (value.number(), Decimal::Finite),
            Some(term) => (
                None,
                term.name()
                    .and_then(|name| {
                        scales
                            .get(name)
                            .copied()
                            .map(Decimal::Places)
                            .or_else(|| types.get(name).map(bound))
                    })
                    .unwrap_or(Decimal::Finite),
            ),
            None => (None, Decimal::Finite),
        };
        let (a, left) = operand("of");
        let (b, right) = operand(op.rhs());
        let a = a
            .as_ref()
            .map_or(Operand::Variable(left), Operand::Constant);
        let b = b
            .as_ref()
            .map_or(Operand::Variable(right), Operand::Constant);
        let expr = match op {
            Operation::Sum => Expression::Add(a, b),
            Operation::Difference => Expression::Subtract(a, b),
            Operation::Product => Expression::Multiply(a, b),
            Operation::Quotient => Expression::Divide(a, b),
        };
        let result = expr
            .check(target, mode)
            .map_err(|e| fail(format!("decimal {op:?}: {e}")))?;
        let mut changed = false;
        if let (Some(name), Decimal::Places(scale)) = (output, result)
            && scales.get(name).is_none_or(|previous| scale < *previous)
        {
            scales.insert(name.to_owned(), scale);
            changed = true;
        }
        if mode.is_some()
            && places.is_none()
            && let Decimal::Places(n) = target
        {
            params.insert("places".into(), Term::Constant(Value::from(n)));
        }
        Ok(changed)
    }
}
