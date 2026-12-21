//! Local decimal inference. Prove a bound from inputs before considering
//! the destination. An output constraint cannot narrow the inputs to make
//! an otherwise lossy operation look exact.

use dialog_number::{DecimalError, Number, Rounding};

/// Values admitted unchanged by a decimal view.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decimal {
    /// Any finite decimal.
    Finite,
    /// At most this many places after the point.
    Places(u32),
}

impl Decimal {
    /// Whether asserting this value through the view would preserve it.
    pub fn holds(self, value: &Number) -> bool {
        value.decimal_scale().is_some_and(|scale| match self {
            Self::Finite => true,
            Self::Places(n) => scale <= u64::from(n),
        })
    }

    /// A typed read hides non-finite values and floors to the view's scale.
    pub fn read(self, value: &Number) -> Result<Option<Number>, DecimalError> {
        if value.decimal_scale().is_none() {
            return Ok(None);
        }
        match self {
            Self::Finite => Ok(Some(value.clone())),
            Self::Places(n) => value.decimal_round(n, Rounding::Floor).map(Some),
        }
    }

    fn of(value: &Number) -> Result<Self, DecimalError> {
        let scale = value.decimal_scale().ok_or(DecimalError::NonFinite)?;
        Ok(u32::try_from(scale).map_or(Self::Finite, Self::Places))
    }

    fn combine(self, other: Self, op: fn(u32, u32) -> Option<u32>) -> Self {
        match (self, other) {
            (Self::Places(a), Self::Places(b)) => op(a, b).map_or(Self::Finite, Self::Places),
            _ => Self::Finite,
        }
    }
}

/// The information available about an operand at compile time.
#[derive(Clone, Copy, Debug)]
pub enum Operand<'a> {
    /// A constant can participate in cancellation proofs.
    Constant(&'a Number),
    /// The declaration must cover all future rows.
    Variable(Decimal),
}

impl Operand<'_> {
    fn bound(self) -> Result<Decimal, DecimalError> {
        match self {
            Self::Constant(value) => Decimal::of(value),
            Self::Variable(bound) => Ok(bound),
        }
    }
}

/// Decimal expressions whose output precision depends on their operands.
#[derive(Clone, Copy, Debug)]
pub enum Expression<'a> {
    /// Binary addition.
    Add(Operand<'a>, Operand<'a>),
    /// Binary subtraction.
    Subtract(Operand<'a>, Operand<'a>),
    /// Binary multiplication.
    Multiply(Operand<'a>, Operand<'a>),
    /// Decimal division.
    Divide(Operand<'a>, Operand<'a>),
    /// Sum of a column.
    Sum(Decimal),
    /// Mean over a group with an unknown number of present inputs.
    Average,
}

/// Why an expression cannot produce the requested decimal result.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum CheckError {
    /// The exact answer may have more places than the destination.
    #[error(
        "result may need {required} places, destination allows {allowed}. Widen it or specify rounding"
    )]
    Narrowing {
        /// Sufficient precision for the exact result.
        required: u32,
        /// Precision of the destination.
        allowed: u32,
    },
    /// No sufficient scale could be established.
    #[error("cannot prove exact decimal fit. Specify a rounding mode and a result scale")]
    RoundingRequired,
    /// A mode by itself cannot pick a unit.
    #[error("rounding needs a result type with a fixed number of decimal places")]
    ScaleRequired,
    /// Invalid constant expression.
    #[error(transparent)]
    Arithmetic(#[from] DecimalError),
}

impl Expression<'_> {
    /// Check a producer's result against its declared destination. Use
    /// `Finite` for an unconstrained result. Returns the inferred bound for
    /// subsequent operations, which can be tighter than the declaration.
    pub fn check(self, target: Decimal, rounding: Option<Rounding>) -> Result<Decimal, CheckError> {
        let bound = match self.infer() {
            Ok(bound) => bound,
            Err(DecimalError::Repeating) => None,
            Err(error) => return Err(error.into()),
        };
        if rounding.is_some() {
            return match target {
                Decimal::Places(_) => Ok(target),
                Decimal::Finite => Err(CheckError::ScaleRequired),
            };
        }
        match (bound, target) {
            (Some(Decimal::Places(required)), Decimal::Places(allowed)) if required > allowed => {
                Err(CheckError::Narrowing { required, allowed })
            }
            (None, _) | (Some(Decimal::Finite), Decimal::Places(_)) => {
                Err(CheckError::RoundingRequired)
            }
            (Some(bound), _) => Ok(bound),
        }
    }

    fn infer(self) -> Result<Option<Decimal>, DecimalError> {
        use Operand::Constant;
        let bound = match self {
            Self::Add(Constant(a), Constant(b)) => Decimal::of(&a.decimal_add(b)?),
            Self::Subtract(Constant(a), Constant(b)) => Decimal::of(&a.decimal_subtract(b)?),
            Self::Multiply(Constant(a), Constant(b)) => Decimal::of(&a.decimal_multiply(b)?),
            Self::Divide(Constant(a), Constant(b)) => Decimal::of(&a.decimal_divide(b)?),
            Self::Add(a, b) | Self::Subtract(a, b) => {
                Ok(a.bound()?.combine(b.bound()?, |x, y| Some(x.max(y))))
            }
            Self::Multiply(a, b) => Ok(a.bound()?.combine(b.bound()?, u32::checked_add)),
            Self::Divide(a, Constant(b)) => {
                // If 1/b terminates, multiplying by it is a sufficient
                // bound for every dividend, including negative amounts.
                let reciprocal = Number::from(1i128).decimal_divide(b)?;
                Ok(a.bound()?
                    .combine(Decimal::of(&reciprocal)?, u32::checked_add))
            }
            Self::Divide(a, _) => {
                a.bound()?;
                return Ok(None);
            }
            Self::Sum(bound) => Ok(bound),
            Self::Average => return Ok(None),
        }?;
        Ok(Some(bound))
    }
}

#[cfg(test)]
mod tests {
    use super::CheckError::*;
    use super::Decimal::*;
    use super::Expression::*;
    use super::Operand::*;
    use super::*;

    #[dialog_common::test]
    fn it_requires_an_explicit_choice_only_when_exact_fit_is_unproven() {
        let one = Number::from(1i128);
        let three = Number::from(3i128);
        let eight = Number::from(8i128);
        let eighth = Divide(Constant(&one), Constant(&eight));
        assert_eq!(eighth.check(Finite, None), Ok(Places(3)));
        assert_eq!(
            eighth.check(Places(2), None),
            Err(Narrowing {
                required: 3,
                allowed: 2
            })
        );
        let third = Divide(Constant(&one), Constant(&three));
        let variable = Divide(Constant(&one), Variable(Finite));
        for expr in [third, variable, Average] {
            assert_eq!(expr.check(Finite, None), Err(RoundingRequired));
            assert_eq!(expr.check(Places(2), None), Err(RoundingRequired));
            assert_eq!(
                expr.check(Finite, Some(Rounding::Floor)),
                Err(ScaleRequired)
            );
            assert_eq!(
                expr.check(Places(2), Some(Rounding::Nearest)),
                Ok(Places(2))
            );
        }
        assert_eq!(
            Divide(Constant(&three), Constant(&three)).check(Places(0), None),
            Ok(Places(0))
        );
        assert_eq!(
            Divide(Variable(Places(2)), Constant(&eight)).check(Finite, None),
            Ok(Places(5))
        );
        assert_eq!(
            Divide(Variable(Finite), Constant(&eight)).check(Finite, None),
            Ok(Finite)
        );
        assert_eq!(
            Divide(Variable(Finite), Constant(&Number::ZERO))
                .check(Places(2), Some(Rounding::Floor)),
            Err(Arithmetic(DecimalError::DivisionByZero))
        );
    }

    #[dialog_common::test]
    fn it_infers_scale_before_checking_the_destination() {
        let a = Variable(Places(2));
        let b = Variable(Places(3));
        for expr in [Add(a, b), Subtract(a, b), Sum(Places(3))] {
            assert_eq!(expr.check(Finite, None), Ok(Places(3)));
        }
        assert_eq!(Multiply(a, b).check(Finite, None), Ok(Places(5)));
        assert_eq!(
            Multiply(a, a).check(Places(2), None),
            Err(Narrowing {
                required: 4,
                allowed: 2
            })
        );
        assert_eq!(
            Multiply(a, a).check(Places(2), Some(Rounding::Truncate)),
            Ok(Places(2))
        );
        assert_eq!(
            Add(a, Variable(Finite)).check(Places(2), None),
            Err(RoundingRequired)
        );
    }

    #[dialog_common::test]
    fn it_distinguishes_a_read_from_an_assertion() {
        let price = Places(2);
        let raw = "-4.369".parse::<Number>().unwrap();
        let observed = "-4.370".parse::<Number>().unwrap();
        assert!(!price.holds(&raw));
        assert!(price.holds(&observed));
        assert_eq!(price.read(&raw), Ok(Some(observed)));
        assert_eq!(Finite.read(&Number::INFINITY), Ok(None));
        assert!(Finite.holds(&raw));
    }
}
