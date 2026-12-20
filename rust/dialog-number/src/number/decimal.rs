//! Exact operations on the finite part of the ordered number domain.

use super::{Number, Repr};
use crate::varint;
use num_bigint::{BigInt, Sign};
use num_integer::Integer;
use std::str::FromStr;

/// How to choose between adjacent multiples of the target unit.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Rounding {
    /// Toward negative infinity, as on a read through a scaled view.
    Floor,
    /// Toward zero.
    Truncate,
    /// Closest, with ties away from zero, as in Dialog's round formula.
    Nearest,
}

/// Failure to produce a finite decimal. A work limit never rounds a result.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum DecimalError {
    /// Expected a signed decimal literal with an optional decimal exponent.
    #[error("invalid decimal literal")]
    Syntax,
    /// NaN and infinities cannot participate in finite decimal arithmetic.
    #[error("expected a finite decimal")]
    NonFinite,
    /// No quotient exists.
    #[error("division by zero")]
    DivisionByZero,
    /// The reduced denominator contains a prime factor other than two or five.
    #[error("nonterminating decimal quotient requires explicit rounding")]
    Repeating,
    /// The result exceeds the key exponent range or the arithmetic work limit.
    #[error("decimal exceeds the supported exponent or arithmetic work limit")]
    Limit,
}

// Limit expansion to one full span of base-100 key exponents. In
// particular a requested scale must never become an unchecked allocation.
const MAX_SHIFT: u32 = 4 * varint::MAX;

/// The most places after the decimal point a number may have and still be
/// read as a decimal. A commit refuses to write a number with more, and a
/// read through a decimal or integer type omits one, a peer's included,
/// whatever the type's places, so every peer omits the same numbers. It is
/// one under the arithmetic work limit.
pub const MAX_DECIMAL_PLACES: u64 = MAX_SHIFT as u64 - 1;

fn power(shift: i64) -> Result<BigInt, DecimalError> {
    let shift = u32::try_from(shift).map_err(|_| DecimalError::Limit)?;
    if shift > MAX_SHIFT {
        return Err(DecimalError::Limit);
    }
    Ok(BigInt::from(10).pow(shift))
}

impl FromStr for Number {
    type Err = DecimalError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let negative = text.starts_with('-');
        let text = text.strip_prefix(['+', '-']).unwrap_or(text);
        let (mantissa, power) = match text.split_once(['e', 'E']) {
            Some((m, e)) => (m, e.parse::<i32>().map_err(|_| DecimalError::Syntax)?),
            None => (text, 0),
        };
        let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        if (whole.is_empty() && fraction.is_empty())
            || !whole
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        {
            return Err(DecimalError::Syntax);
        }
        let digits = whole
            .bytes()
            .chain(fraction.bytes())
            .skip_while(|b| *b == b'0');
        // Align pairs at the decimal point, including an odd power of ten.
        let mut decimal: Vec<_> = digits.map(|b| b - b'0').collect();
        if decimal.is_empty() {
            return Ok(Self::ZERO);
        }
        let point = decimal.len() as i64 + i64::from(power) - fraction.len() as i64;
        let exponent = (point + 1).div_euclid(2);
        if point % 2 != 0 {
            decimal.insert(0, 0);
        }
        if decimal.len() % 2 != 0 {
            decimal.push(0);
        }
        let digits: Vec<_> = decimal
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| 10 * pair[0] + pair[1])
            .collect();
        Self::finite(negative, exponent, digits)
    }
}

impl Number {
    /// Whether this is a finite number with more places than
    /// [`MAX_DECIMAL_PLACES`]: one no commit writes, and one a read through
    /// a decimal or integer type omits.
    pub fn exceeds_decimal_places(&self) -> bool {
        self.decimal_scale()
            .is_some_and(|scale| scale > MAX_DECIMAL_PLACES)
    }

    /// Fewest decimal places needed to express this value, ignoring trailing
    /// zeros. Non-finite numbers have no scale.
    pub fn decimal_scale(&self) -> Option<u64> {
        match &self.0 {
            Repr::Zero => Some(0),
            Repr::Finite {
                exponent, digits, ..
            } => {
                let places = 2 * (digits.len() as i64 - i64::from(*exponent));
                Some((places - i64::from(digits.last()? % 10 == 0)).max(0) as u64)
            }
            _ => None,
        }
    }

    // Signed coefficient times 10^power. Keep the exponent separate so
    // compact inputs need no padding until an operation actually aligns them.
    fn parts(&self) -> Result<(BigInt, i64), DecimalError> {
        match &self.0 {
            Repr::Zero => Ok((BigInt::ZERO, 0)),
            Repr::Finite {
                negative,
                exponent,
                digits,
            } => {
                let sign = if *negative { Sign::Minus } else { Sign::Plus };
                let coefficient =
                    BigInt::from_radix_be(sign, digits, 100).ok_or(DecimalError::Syntax)?;
                Ok((
                    coefficient,
                    2 * (i64::from(*exponent) - digits.len() as i64),
                ))
            }
            _ => Err(DecimalError::NonFinite),
        }
    }

    fn from_parts(mut coefficient: BigInt, power: i64) -> Result<Self, DecimalError> {
        if coefficient == BigInt::ZERO {
            return Ok(Self::ZERO);
        }
        if power % 2 != 0 {
            coefficient *= 10;
        }
        let (sign, digits) = coefficient.to_radix_be(100);
        let exponent = power.div_euclid(2) + digits.len() as i64;
        Self::finite(sign == Sign::Minus, exponent, digits)
    }

    // Both literals and arithmetic arrive with the first significant
    // base-100 digit aligned. Drop redundant low pairs without moving it.
    fn finite(negative: bool, exponent: i64, mut digits: Vec<u8>) -> Result<Self, DecimalError> {
        if exponent.unsigned_abs() > u64::from(varint::MAX) {
            return Err(DecimalError::Limit);
        }
        while digits.last() == Some(&0) {
            digits.pop();
        }
        Ok(Self(Repr::Finite {
            negative,
            exponent: exponent as i32,
            digits,
        }))
    }

    /// Exact sum of two finite decimals.
    pub fn decimal_add(&self, rhs: &Self) -> Result<Self, DecimalError> {
        self.combine(rhs, false)
    }

    /// Exact difference of two finite decimals.
    pub fn decimal_subtract(&self, rhs: &Self) -> Result<Self, DecimalError> {
        self.combine(rhs, true)
    }

    fn combine(&self, rhs: &Self, subtract: bool) -> Result<Self, DecimalError> {
        let (a, x) = self.parts()?;
        let (b, y) = rhs.parts()?;
        let e = x.min(y);
        let b = if subtract { -b } else { b };
        Self::from_parts(a * power(x - e)? + b * power(y - e)?, e)
    }

    /// Exact product of two finite decimals.
    pub fn decimal_multiply(&self, rhs: &Self) -> Result<Self, DecimalError> {
        let (a, x) = self.parts()?;
        let (b, y) = rhs.parts()?;
        Self::from_parts(a * b, x + y)
    }

    /// Exact quotient. A repeating result is an error, never an approximation.
    pub fn decimal_divide(&self, rhs: &Self) -> Result<Self, DecimalError> {
        let (a, x) = self.parts()?;
        let (b, y) = rhs.parts()?;
        if b == BigInt::ZERO {
            return Err(DecimalError::DivisionByZero);
        }
        let gcd = a.gcd(&b);
        let mut divisor = b / &gcd;
        let twos = divisor
            .trailing_zeros()
            .ok_or(DecimalError::DivisionByZero)?;
        if twos > u64::from(MAX_SHIFT) {
            return Err(DecimalError::Limit);
        }
        divisor >>= twos;
        let mut fives = 0;
        while divisor.is_multiple_of(&BigInt::from(5)) {
            divisor /= 5;
            fives += 1;
            if fives > MAX_SHIFT {
                return Err(DecimalError::Limit);
            }
        }
        if divisor.magnitude().bits() != 1 {
            return Err(DecimalError::Repeating);
        }
        let places = fives.max(twos as u32);
        let factor = BigInt::from(5).pow(places - fives) << (places - twos as u32);
        Self::from_parts((a / gcd) * divisor * factor, x - y - i64::from(places))
    }

    /// Round the exact ratio once, directly to the requested number of places.
    pub fn decimal_divide_rounded(
        &self,
        rhs: &Self,
        places: u32,
        mode: Rounding,
    ) -> Result<Self, DecimalError> {
        let (mut a, x) = self.parts()?;
        let (mut b, y) = rhs.parts()?;
        if b == BigInt::ZERO {
            return Err(DecimalError::DivisionByZero);
        }
        let shift = x - y + i64::from(places);
        if shift >= 0 {
            a *= power(shift)?;
        } else {
            b *= power(-shift)?;
        }
        let (mut quotient, remainder) = a.div_rem(&b);
        let negative = a.sign() != b.sign();
        let adjust = match mode {
            Rounding::Floor => negative && remainder != BigInt::ZERO,
            Rounding::Truncate => false,
            Rounding::Nearest => (remainder.magnitude() << 1u32) >= *b.magnitude(),
        };
        if adjust {
            quotient += if negative { -1 } else { 1 };
        }
        Self::from_parts(quotient, -i64::from(places))
    }

    /// Round a finite decimal to a multiple of 10^-places, as a read
    /// through a decimal or integer view does. A number with more than
    /// [`MAX_DECIMAL_PLACES`] places is refused whatever the target, so
    /// every view omits the same numbers. A result past the key exponent
    /// range, such as a floor of `-(10^135646 - 0.5)` to a whole number,
    /// is refused as well.
    pub fn decimal_round(&self, places: u32, mode: Rounding) -> Result<Self, DecimalError> {
        if self.exceeds_decimal_places() {
            return Err(DecimalError::Limit);
        }
        self.decimal_round_result(places, mode)
    }

    /// Round an arithmetic result exactly, however many places it has: a
    /// rounded formula rounds its exact result once, and the exact result
    /// may have more places than [`MAX_DECIMAL_PLACES`] when the rounded
    /// one does not.
    pub fn decimal_round_result(&self, places: u32, mode: Rounding) -> Result<Self, DecimalError> {
        if self.decimal_scale().ok_or(DecimalError::NonFinite)? <= u64::from(places) {
            return Ok(self.clone());
        }
        self.shortened(places)
            .decimal_divide_rounded(&Self::from(1i128), places, mode)
    }

    // The same number for rounding to `places`, in a few digits. Every mode
    // rounds by the digits down to one base-100 digit past the unit and by
    // whether any digit below those is nonzero, so keep those and put one
    // low digit in place of the rest: the result is exact, and rounding
    // scales a short coefficient whatever the number's length. A number
    // below the kept digits keeps its sign as that one digit at its own
    // exponent, still under half a unit.
    fn shortened(&self, places: u32) -> Self {
        let Repr::Finite {
            negative,
            exponent,
            digits,
        } = &self.0
        else {
            return self.clone();
        };
        let keep = i64::from(*exponent) + i64::from(places.div_ceil(2)) + 1;
        if keep >= digits.len() as i64 {
            return self.clone();
        }
        // Trailing zero pairs are trimmed, so a dropped run is never zero.
        let mut kept = digits[..keep.max(0) as usize].to_vec();
        kept.push(1);
        Self(Repr::Finite {
            negative: *negative,
            exponent: *exponent,
            digits: kept,
        })
    }
}
