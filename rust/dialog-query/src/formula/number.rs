//! Numeric scheme machinery for generic formulas.
//!
//! A generic formula like `Sum<N: Number>` is polymorphic over the
//! numeric value types. The pieces:
//!
//! - [`SchemeBound`] carries the lattice bound a scheme variable
//!   ranges over, as data the `#[derive(Formula)]` macro can emit
//!   into the formula's cells.
//! - [`Number`] is the bound trait for numeric schemes: conversion
//!   to and from [`Value`] plus *fallible* arithmetic. Fallibility
//!   is where the no-implicit-promotion semantics lives — an
//!   operation that cannot produce a value of the same type (a
//!   mixed-type pair, an integer overflow, an integer division by
//!   zero) yields `None`, and the formula yields no rows for that
//!   input: a non-match, never an error and never a coercion (see
//!   `notes/formula-schemes.md`).
//! - [`Numeric`] is the *dynamic* number: an enum over the numeric
//!   [`Value`] variants that itself implements [`Number`] by
//!   delegating same-variant operations and refusing mixed ones.
//!   The engine registers the canonical instantiation
//!   `Formula<Numeric>`, so dynamic evaluation is just another
//!   monomorphization; typed Rust callers use `u64`/`i64`/`f64`.

use crate::corpus::{CorpusTypeError, Type as ValueType, Value};
use crate::type_system::{Primitive, Type as Kind};
use crate::types::{Scalar, TypeDescriptor, Typed};
use std::cmp::Ordering;
use std::fmt::{self, Display};

/// The lattice bound a scheme variable ranges over.
///
/// Every type usable as a formula scheme instantiation reports the
/// *bound of its scheme*, not its own type: all [`Number`]
/// implementors report [`Primitive::NUMERIC`]. This uniformity is
/// load-bearing — a generic formula's cells are built once in a
/// static shared across instantiations, so the bound must not vary
/// by instantiation.
pub trait SchemeBound {
    /// The set of primitive types the scheme variable ranges over.
    const BOUND: Primitive;
}

/// The bound trait for numeric formula schemes.
///
/// Arithmetic is *fallible*: `None` means "no value of this type is
/// the result" — a mixed-type pair (on [`Numeric`]), an integer
/// overflow, a division by zero, or an integer remainder by zero. A
/// formula computing over a `Number` turns `None` into zero output rows.
/// Other floating point follows IEEE-754 and is total.
pub trait Number:
    SchemeBound
    + Scalar
    + PartialEq
    + TryFrom<Value, Error = CorpusTypeError>
    + dialog_common::ConditionalSync
{
    /// This type read as a number that may be negative: the integer
    /// for a natural, itself for an integer or a float. The type of a
    /// difference of two values of this type.
    type Signed: Number;

    /// Addition; `None` on overflow or mixed types.
    fn add(self, other: Self) -> Option<Self>;
    /// Subtraction; `None` on overflow or mixed types.
    fn subtract(self, other: Self) -> Option<Self>;
    /// Subtraction into [`Self::Signed`]: a natural minus a larger
    /// natural is a negative integer, not `None`. `None` on overflow
    /// or mixed types.
    fn subtract_signed(self, other: Self) -> Option<Self::Signed>;
    /// The greatest integer not above this number, as the integer;
    /// `None` when it has none (a non-finite float) or it is past
    /// the integer's range.
    fn floor(self) -> Option<i128>;
    /// This number rounded to the nearest integer, half away from
    /// zero; `None` as for [`Self::floor`].
    fn round(self) -> Option<i128>;
    /// This number with its fraction dropped, toward zero; `None` as
    /// for [`Self::floor`].
    fn truncate(self) -> Option<i128>;
    /// Multiplication; `None` on overflow or mixed types.
    fn multiply(self, other: Self) -> Option<Self>;
    /// Division; `None` on division by zero, of any type, overflow, or
    /// mixed types.
    fn divide(self, other: Self) -> Option<Self>;
    /// Remainder; `None` on a zero divisor (integers), overflow, or
    /// mixed types.
    fn remainder(self, other: Self) -> Option<Self>;
}

macro_rules! impl_integer_number {
    ($ty:ty, $signed:ty) => {
        impl SchemeBound for $ty {
            const BOUND: Primitive = Primitive::NUMERIC;
        }

        impl Number for $ty {
            type Signed = $signed;

            fn add(self, other: Self) -> Option<Self> {
                self.checked_add(other)
            }
            fn subtract(self, other: Self) -> Option<Self> {
                self.checked_sub(other)
            }
            fn subtract_signed(self, other: Self) -> Option<$signed> {
                let a: i128 = i128::try_from(self).ok()?;
                let b: i128 = i128::try_from(other).ok()?;
                <$signed>::try_from(a.checked_sub(b)?).ok()
            }
            fn floor(self) -> Option<i128> {
                i128::try_from(self).ok()
            }
            fn round(self) -> Option<i128> {
                i128::try_from(self).ok()
            }
            fn truncate(self) -> Option<i128> {
                i128::try_from(self).ok()
            }
            fn multiply(self, other: Self) -> Option<Self> {
                self.checked_mul(other)
            }
            fn divide(self, other: Self) -> Option<Self> {
                self.checked_div(other)
            }
            fn remainder(self, other: Self) -> Option<Self> {
                self.checked_rem(other)
            }
        }
    };
}

impl_integer_number!(u64, i64);
impl_integer_number!(i64, i64);
impl_integer_number!(u128, i128);
impl_integer_number!(i128, i128);

/// A float as the integer it rounds to under `round`, the way the
/// band reads a float: through the decimal it prints as, so `1e30`
/// is `10^30` and a float with no finite value has no integer.
fn float_to_integer(float: f64, round: impl FnOnce(f64) -> f64) -> Option<i128> {
    if !float.is_finite() {
        return None;
    }
    match Value::Float(round(float)).viewed_as(ValueType::SignedInt)? {
        Value::SignedInt(integer) => Some(integer),
        _ => None,
    }
}

impl SchemeBound for f64 {
    const BOUND: Primitive = Primitive::NUMERIC;
}

impl Number for f64 {
    type Signed = f64;

    fn add(self, other: Self) -> Option<Self> {
        Some(self + other)
    }
    fn subtract(self, other: Self) -> Option<Self> {
        Some(self - other)
    }
    fn subtract_signed(self, other: Self) -> Option<f64> {
        Some(self - other)
    }
    fn floor(self) -> Option<i128> {
        float_to_integer(self, f64::floor)
    }
    fn round(self) -> Option<i128> {
        float_to_integer(self, f64::round)
    }
    fn truncate(self) -> Option<i128> {
        float_to_integer(self, f64::trunc)
    }
    fn multiply(self, other: Self) -> Option<Self> {
        Some(self * other)
    }
    fn divide(self, other: Self) -> Option<Self> {
        (other != 0.0).then(|| self / other)
    }
    fn remainder(self, other: Self) -> Option<Self> {
        Some(self % other)
    }
}

/// The dynamic number: a numeric [`Value`] with the non-numeric
/// variants excluded.
///
/// Implements [`Number`] by delegating same-variant operations, reading
/// a natural and an integer as integers, and a whole number and a float
/// as floats. The engine registers generic formulas at their `Numeric`
/// instantiation.
#[derive(Clone, Copy, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(untagged)]
pub enum Numeric {
    /// An unsigned 128-bit integer (the width [`Value`] stores).
    UnsignedInt(u128),
    /// A signed 128-bit integer (the width [`Value`] stores).
    SignedInt(i128),
    /// A 64-bit IEEE-754 float.
    Float(f64),
}

impl Numeric {
    fn binary(
        self,
        other: Self,
        u: impl FnOnce(u128, u128) -> Option<u128>,
        i: impl FnOnce(i128, i128) -> Option<i128>,
        f: impl FnOnce(f64, f64) -> Option<f64>,
    ) -> Option<Self> {
        match (self, other) {
            (Numeric::UnsignedInt(a), Numeric::UnsignedInt(b)) => u(a, b).map(Numeric::UnsignedInt),
            (Numeric::SignedInt(a), Numeric::SignedInt(b)) => i(a, b).map(Numeric::SignedInt),
            // A natural and an integer are one band of numbers: the
            // natural is read as the integer it is, and the operation
            // runs on integers. (A natural past the integer's range has
            // no integer reading, and the pair has no value.)
            (Numeric::UnsignedInt(a), Numeric::SignedInt(b)) => {
                i(i128::try_from(a).ok()?, b).map(Numeric::SignedInt)
            }
            (Numeric::SignedInt(a), Numeric::UnsignedInt(b)) => {
                i(a, i128::try_from(b).ok()?).map(Numeric::SignedInt)
            }
            // NaN is not a value: a float operation producing one (`0.0 /
            // 0.0`, `inf - inf`) has no result.
            (Numeric::Float(a), Numeric::Float(b)) => {
                f(a, b).filter(|float| !float.is_nan()).map(Numeric::Float)
            }
            // A whole number and a float compute as floats: the whole
            // number is read as the float nearest it, so one past
            // `2^53` loses what a float cannot hold, as a float reader
            // of it does.
            (a, b) => f(a.as_float(), b.as_float())
                .filter(|float| !float.is_nan())
                .map(Numeric::Float),
        }
    }

    /// This number as the float nearest it.
    fn as_float(self) -> f64 {
        match self {
            Numeric::UnsignedInt(value) => value as f64,
            Numeric::SignedInt(value) => value as f64,
            Numeric::Float(value) => value,
        }
    }
}

impl Numeric {
    /// Convert into the given numeric type *losslessly*: `None` when
    /// the value is not exactly representable there. The literal
    /// adaptation primitive: a polymorphic literal instantiates to a
    /// row's type through this, so a literal never changes value and
    /// data is never coerced.
    ///
    /// A literal is the number it is, however it was written: `1`,
    /// `1.0` and `+1` are one number in the band, so each adapts
    /// wherever it fits exactly. An integer literal adapts to a float
    /// below 2^53; a float literal with no fraction, `1.0`, to a natural
    /// or an integer that holds it. A float with a fraction, `1.5`,
    /// stays a float, and a negative number is no natural.
    pub fn instantiate(self, target: ValueType) -> Option<Numeric> {
        match (self, target) {
            (n @ Numeric::UnsignedInt(_), ValueType::UnsignedInt) => Some(n),
            (n @ Numeric::SignedInt(_), ValueType::SignedInt) => Some(n),
            (n @ Numeric::Float(_), ValueType::Float) => Some(n),
            (Numeric::UnsignedInt(v), ValueType::SignedInt) => {
                i128::try_from(v).ok().map(Numeric::SignedInt)
            }
            (Numeric::SignedInt(v), ValueType::UnsignedInt) => {
                u128::try_from(v).ok().map(Numeric::UnsignedInt)
            }
            (Numeric::UnsignedInt(v), ValueType::Float) => {
                let f = v as f64;
                (f.is_finite() && f as u128 == v && f >= 0.0).then_some(Numeric::Float(f))
            }
            (Numeric::SignedInt(v), ValueType::Float) => {
                let f = v as f64;
                (f.is_finite() && f as i128 == v).then_some(Numeric::Float(f))
            }
            (Numeric::Float(f), ValueType::UnsignedInt) => {
                let whole = Numeric::whole(f)?;
                u128::try_from(whole).ok().map(Numeric::UnsignedInt)
            }
            (Numeric::Float(f), ValueType::SignedInt) => Numeric::whole(f).map(Numeric::SignedInt),
            _ => None,
        }
    }

    /// The whole number the float `float` is exactly: `None` for one
    /// with a fraction, one that is not finite, or one past the
    /// integer's range. `-0.0` is `0`.
    fn whole(float: f64) -> Option<i128> {
        if !float.is_finite() || float.fract() != 0.0 {
            return None;
        }
        // `i128::MAX as f64` rounds up to 2^127, past the range: a float
        // at or past it has no integer, and `as` would saturate.
        const LIMIT: f64 = 170_141_183_460_469_231_731_687_303_715_884_105_728.0;
        if !(-LIMIT..LIMIT).contains(&float) {
            return None;
        }
        let whole = float as i128;
        (whole as f64 == float).then_some(whole)
    }

    /// A literal in a formula as a value of `target`, what it adapts to
    /// in a row of that type: as [`Self::instantiate`], but a whole number
    /// flowing into a float takes the float nearest it (the maintainer,
    /// 2026-12-15: a literal flowing into a float type takes the nearest
    /// value of that type, and is refused only past the type's range,
    /// which no whole number of 128 bits is for a 64-bit float). A
    /// literal into a natural or an integer is held exactly or not at all.
    pub fn adapt(self, target: ValueType) -> Option<Numeric> {
        match (self, target) {
            (Numeric::UnsignedInt(v), ValueType::Float) => Some(Numeric::Float(v as f64)),
            (Numeric::SignedInt(v), ValueType::Float) => Some(Numeric::Float(v as f64)),
            _ => self.instantiate(target),
        }
    }

    /// The numeric [`ValueType`] of this variant.
    pub fn value_type(&self) -> ValueType {
        match self {
            Numeric::UnsignedInt(_) => ValueType::UnsignedInt,
            Numeric::SignedInt(_) => ValueType::SignedInt,
            Numeric::Float(_) => ValueType::Float,
        }
    }

    /// Same-variant ordering: `None` for mixed variants (the strict
    /// no-promotion semantics, exactly like the arithmetic) and for
    /// incomparable floats (NaN).
    pub fn compare(self, other: Self) -> Option<Ordering> {
        match (self, other) {
            (Numeric::UnsignedInt(a), Numeric::UnsignedInt(b)) => Some(a.cmp(&b)),
            (Numeric::SignedInt(a), Numeric::SignedInt(b)) => Some(a.cmp(&b)),
            (Numeric::Float(a), Numeric::Float(b)) => a.partial_cmp(&b),
            _ => None,
        }
    }

    /// The set of numeric types this value adapts to as a literal of a
    /// formula ([`Self::adapt`]) — the kind a polymorphic literal contributes to
    /// inference (so `1` and `1.0` do not pin a scheme, while `1.5` pins it
    /// to Float).
    pub fn admissible(&self) -> Primitive {
        let mut set = Primitive::EMPTY;
        for target in [
            ValueType::UnsignedInt,
            ValueType::SignedInt,
            ValueType::Float,
        ] {
            if self.adapt(target).is_some() {
                set = set.union(Primitive::singleton(target));
            }
        }
        set
    }
}

impl Numeric {
    /// The number a literal in arithmetic computes with. A rule holds a whole
    /// number past 64 bits by its digits, as a decimal, which no arithmetic
    /// takes: it is the whole number it writes, or the float nearest it where
    /// 128 bits do not hold it. `None` for a value that is no number, and for
    /// a decimal past every float. A decimal that is data is no literal, and
    /// is not read so.
    pub(crate) fn literal(value: &Value) -> Option<Self> {
        let Value::Decimal(decimal) = value else {
            return Numeric::try_from(value.clone()).ok();
        };
        if let Some(natural) = decimal.to_u128() {
            return Some(Numeric::UnsignedInt(natural));
        }
        if let Some(integer) = decimal.to_i128() {
            return Some(Numeric::SignedInt(integer));
        }
        let float = decimal.to_f64();
        float.is_finite().then_some(Numeric::Float(float))
    }
}

impl TryFrom<Value> for Numeric {
    type Error = CorpusTypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::UnsignedInt(v) => Ok(Numeric::UnsignedInt(v)),
            Value::SignedInt(v) => Ok(Numeric::SignedInt(v)),
            Value::Float(v) => Ok(Numeric::Float(v)),
            other => Err(CorpusTypeError::TypeMismatch(
                ValueType::Float,
                other.data_type(),
            )),
        }
    }
}

impl From<Numeric> for Value {
    fn from(n: Numeric) -> Self {
        match n {
            Numeric::UnsignedInt(v) => Value::UnsignedInt(v),
            Numeric::SignedInt(v) => Value::SignedInt(v),
            Numeric::Float(v) => Value::Float(v),
        }
    }
}

impl Display for Numeric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Numeric::UnsignedInt(v) => write!(f, "{v}"),
            Numeric::SignedInt(v) => write!(f, "{v}"),
            Numeric::Float(v) => write!(f, "{v}"),
        }
    }
}

/// Descriptor for the dynamic [`Numeric`] type: no single storage
/// tag, kind is the NUMERIC set.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct NumericDescriptor;

impl TypeDescriptor for NumericDescriptor {
    const TYPE: Option<ValueType> = None;

    fn kind(&self) -> Option<Kind> {
        Some(Kind::from(Primitive::NUMERIC))
    }
}

impl Typed for Numeric {
    type Descriptor = NumericDescriptor;
}

impl Scalar for Numeric {}

impl SchemeBound for Numeric {
    const BOUND: Primitive = Primitive::NUMERIC;
}

impl Number for Numeric {
    type Signed = Numeric;

    fn add(self, other: Self) -> Option<Self> {
        self.binary(other, u128::checked_add, i128::checked_add, |a, b| {
            Some(a + b)
        })
    }
    fn subtract(self, other: Self) -> Option<Self> {
        self.binary(other, u128::checked_sub, i128::checked_sub, |a, b| {
            Some(a - b)
        })
    }
    fn subtract_signed(self, other: Self) -> Option<Self> {
        match (self, other) {
            // Two naturals subtract as integers, so the difference
            // may be negative. A difference that is not is the natural
            // it is, the form the band stores a non-negative number in.
            (Numeric::UnsignedInt(a), Numeric::UnsignedInt(b)) => {
                if a >= b {
                    return Some(Numeric::UnsignedInt(a - b));
                }
                let a = i128::try_from(a).ok()?;
                let b = i128::try_from(b).ok()?;
                a.checked_sub(b).map(Numeric::SignedInt)
            }
            (a, b) => a.subtract(b),
        }
    }
    fn floor(self) -> Option<i128> {
        match self {
            Numeric::UnsignedInt(natural) => Number::floor(natural),
            Numeric::SignedInt(integer) => Some(integer),
            Numeric::Float(float) => Number::floor(float),
        }
    }
    fn round(self) -> Option<i128> {
        match self {
            Numeric::UnsignedInt(natural) => Number::round(natural),
            Numeric::SignedInt(integer) => Some(integer),
            Numeric::Float(float) => Number::round(float),
        }
    }
    fn truncate(self) -> Option<i128> {
        match self {
            Numeric::UnsignedInt(natural) => Number::truncate(natural),
            Numeric::SignedInt(integer) => Some(integer),
            Numeric::Float(float) => Number::truncate(float),
        }
    }
    fn multiply(self, other: Self) -> Option<Self> {
        self.binary(other, u128::checked_mul, i128::checked_mul, |a, b| {
            Some(a * b)
        })
    }
    fn divide(self, other: Self) -> Option<Self> {
        self.binary(other, u128::checked_div, i128::checked_div, |a, b| {
            a.divide(b)
        })
    }
    fn remainder(self, other: Self) -> Option<Self> {
        self.binary(other, u128::checked_rem, i128::checked_rem, |a, b| {
            Some(a % b)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[dialog_common::test]
    fn it_computes_within_one_variant() {
        let a = Numeric::UnsignedInt(2);
        let b = Numeric::UnsignedInt(3);
        assert_eq!(a.add(b), Some(Numeric::UnsignedInt(5)));

        let a = Numeric::Float(2.0);
        let b = Numeric::Float(1.5);
        assert_eq!(a.add(b), Some(Numeric::Float(3.5)));
    }

    /// NaN is not a value, so a float operation whose IEEE result is
    /// NaN has no result, where one producing an infinity has. A division
    /// by zero has none, as one of whole numbers has none.
    #[dialog_common::test]
    fn it_yields_no_nan() {
        assert_eq!(Numeric::Float(0.0).divide(Numeric::Float(0.0)), None);
        assert_eq!(
            Numeric::Float(f64::INFINITY).subtract(Numeric::Float(f64::INFINITY)),
            None
        );
        assert_eq!(
            Numeric::Float(f64::MAX).add(Numeric::Float(f64::MAX)),
            Some(Numeric::Float(f64::INFINITY))
        );
        for zero in [
            Numeric::Float(0.0),
            Numeric::Float(-0.0),
            Numeric::UnsignedInt(0),
            Numeric::SignedInt(0),
        ] {
            assert_eq!(Numeric::Float(1.0).divide(zero), None);
            assert_eq!(Numeric::UnsignedInt(1).divide(zero), None);
        }
    }

    /// A whole number and a float compute as floats, whichever side
    /// each is on and whatever the operation; a natural and an integer
    /// still compute as integers.
    #[dialog_common::test]
    fn it_computes_a_whole_number_and_a_float_as_floats() {
        let natural = Numeric::UnsignedInt(3);
        let integer = Numeric::SignedInt(-5);
        let float = Numeric::Float(2.5);
        assert_eq!(natural.add(float), Some(Numeric::Float(5.5)));
        assert_eq!(float.add(natural), Some(Numeric::Float(5.5)));
        assert_eq!(integer.add(float), Some(Numeric::Float(-2.5)));
        assert_eq!(natural.subtract(float), Some(Numeric::Float(0.5)));
        assert_eq!(float.multiply(natural), Some(Numeric::Float(7.5)));
        assert_eq!(natural.divide(float), Some(Numeric::Float(1.2)));
        assert_eq!(natural.remainder(float), Some(Numeric::Float(0.5)));
        assert_eq!(natural.add(integer), Some(Numeric::SignedInt(-2)));
    }

    /// A whole number past `2^53` mixed with a float computes as a float
    /// and loses what a float cannot hold: `2^53 + 1` reads as `2^53`, so
    /// adding `0.5` gives `2^53`, as a float reader of `2^53 + 1` would see.
    #[dialog_common::test]
    fn it_loses_a_whole_number_past_two_to_the_fifty_three_to_the_float() {
        let past = Numeric::UnsignedInt((1u128 << 53) + 1);
        assert_eq!(
            past.add(Numeric::Float(0.5)),
            Some(Numeric::Float(9_007_199_254_740_992.0))
        );
    }

    /// Integer edge cases produce no value instead of wrapping or
    /// trapping: overflow and zero division are non-matches.
    #[dialog_common::test]
    fn it_refuses_overflow_and_zero_division() {
        assert_eq!(u64::MAX.add(1), None);
        assert_eq!(0u64.subtract(1), None);
        assert_eq!(1u64.divide(0), None);
        assert_eq!(
            Numeric::SignedInt(i128::MIN).divide(Numeric::SignedInt(-1)),
            None
        );
        assert_eq!(1f64.divide(0.0), None);
        assert_eq!(1f64.divide(-0.0), None);
    }

    /// The dynamic descriptor reports the NUMERIC set as its kind.
    #[dialog_common::test]
    fn it_reports_the_numeric_kind() {
        let kind = NumericDescriptor.kind().expect("kind");
        assert_eq!(kind.primitive_part(), Primitive::NUMERIC);
    }

    /// Lossless instantiation: integer literals adapt wherever they
    /// fit exactly; floats stay float; nothing ever changes value.
    #[dialog_common::test]
    fn it_instantiates_losslessly() {
        let one = Numeric::UnsignedInt(1);
        assert_eq!(
            one.instantiate(ValueType::SignedInt),
            Some(Numeric::SignedInt(1))
        );
        assert_eq!(one.instantiate(ValueType::Float), Some(Numeric::Float(1.0)));

        // Above 2^53 a float is no longer exact.
        let big = Numeric::UnsignedInt((1u128 << 53) + 1);
        assert_eq!(big.instantiate(ValueType::Float), None);
        assert!(big.instantiate(ValueType::SignedInt).is_some());

        // Negatives have no unsigned form.
        let neg = Numeric::SignedInt(-1);
        assert_eq!(neg.instantiate(ValueType::UnsignedInt), None);
        assert_eq!(
            neg.instantiate(ValueType::Float),
            Some(Numeric::Float(-1.0))
        );

        // A float with a fraction stays a float.
        let frac = Numeric::Float(1.5);
        assert_eq!(frac.instantiate(ValueType::UnsignedInt), None);
        assert_eq!(frac.instantiate(ValueType::SignedInt), None);
    }

    /// A float literal with no fraction is the whole number it is, one
    /// number with the integer written so: it adapts to a natural or an
    /// integer that holds it exactly. One with a fraction, a negative one
    /// into a natural, and one that is no finite number, do not.
    #[dialog_common::test]
    fn it_instantiates_a_whole_float_literal_as_the_whole_number_it_is() {
        let one = Numeric::Float(1.0);
        assert_eq!(
            one.instantiate(ValueType::UnsignedInt),
            Some(Numeric::UnsignedInt(1))
        );
        assert_eq!(
            one.instantiate(ValueType::SignedInt),
            Some(Numeric::SignedInt(1))
        );
        assert_eq!(one.admissible(), Primitive::NUMERIC);
        let negative = Numeric::Float(-3.0);
        assert_eq!(negative.instantiate(ValueType::UnsignedInt), None);
        assert_eq!(
            negative.instantiate(ValueType::SignedInt),
            Some(Numeric::SignedInt(-3))
        );
        assert_eq!(
            Numeric::Float(-0.0).instantiate(ValueType::UnsignedInt),
            Some(Numeric::UnsignedInt(0))
        );
        // 2^127 is past the integer's range; 2^100 is whole and held.
        let past = Numeric::Float(2f64.powi(127));
        assert_eq!(past.instantiate(ValueType::SignedInt), None);
        assert_eq!(
            Numeric::Float(2f64.powi(100)).instantiate(ValueType::UnsignedInt),
            Some(Numeric::UnsignedInt(1u128 << 100))
        );
        for float in [f64::INFINITY, f64::NEG_INFINITY, f64::NAN, 0.5] {
            assert_eq!(
                Numeric::Float(float).instantiate(ValueType::SignedInt),
                None,
                "{float}"
            );
        }
    }

    /// A literal of a formula adapts to a float as the float nearest it,
    /// past 2^53 too (the maintainer, 2026-12-15); to a natural or an
    /// integer only exactly. `instantiate`, what a comparison adapts a
    /// literal by, stays exact.
    #[dialog_common::test]
    fn it_adapts_a_formula_literal_to_the_nearest_float() {
        let big = Numeric::UnsignedInt((1u128 << 53) + 1);
        assert_eq!(
            big.adapt(ValueType::Float),
            Some(Numeric::Float(9_007_199_254_740_992.0))
        );
        assert_eq!(big.instantiate(ValueType::Float), None);
        assert!(big.admissible().contains(ValueType::Float));
        assert_eq!(
            Numeric::UnsignedInt(u128::MAX).adapt(ValueType::Float),
            Some(Numeric::Float(u128::MAX as f64))
        );
        assert_eq!(
            Numeric::SignedInt(-3).adapt(ValueType::Float),
            Some(Numeric::Float(-3.0))
        );
        assert_eq!(Numeric::Float(1.5).adapt(ValueType::SignedInt), None);
        assert_eq!(Numeric::SignedInt(-1).adapt(ValueType::UnsignedInt), None);
        assert_eq!(
            Numeric::Float(2.0).adapt(ValueType::UnsignedInt),
            Some(Numeric::UnsignedInt(2))
        );
    }

    /// The admissible set is what a polymorphic literal contributes
    /// to inference.
    #[dialog_common::test]
    fn it_reports_admissible_sets() {
        assert_eq!(Numeric::UnsignedInt(1).admissible(), Primitive::NUMERIC);
        assert_eq!(
            Numeric::Float(1.5).admissible(),
            Primitive::singleton(ValueType::Float)
        );
        let neg = Numeric::SignedInt(-1).admissible();
        assert!(!neg.contains(ValueType::UnsignedInt));
        assert!(neg.contains(ValueType::SignedInt));
        assert!(neg.contains(ValueType::Float));
    }

    /// Round trip through Value preserves the variant.
    #[dialog_common::test]
    fn it_round_trips_values() -> anyhow::Result<()> {
        for v in [
            Value::UnsignedInt(7),
            Value::SignedInt(-7),
            Value::Float(0.5),
        ] {
            let n = Numeric::try_from(v.clone())?;
            assert_eq!(Value::from(n), v);
        }
        assert!(Numeric::try_from(Value::String("x".into())).is_err());
        Ok(())
    }
}
