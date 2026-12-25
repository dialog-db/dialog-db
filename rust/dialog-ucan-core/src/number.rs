//! [`Ipld`] numerics.

use std::cmp::Ordering;

use ipld_core::ipld::Ipld;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[cfg(any(test, feature = "test_utils"))]
use arbitrary::Arbitrary;

/// The union of [`Ipld`] numeric types
///
/// This is helpful when comparing different numeric types, such as
/// bounds checking in [`Predicate`]s.
///
/// [`Predicate`]: crate::delegation::policy::predicate::Predicate
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
// Preserve the wire type. Trying the untagged float variant first on
// deserialization can turn integer policy bounds into floats, changing the
// encoded delegation and its proof CID.
#[serde(untagged, try_from = "Ipld")]
#[cfg_attr(any(test, feature = "test_utils"), derive(Arbitrary))]
pub enum Number {
    /// Designate a floating point number
    Float(f64),

    /// Designate an integer
    Integer(i128),
}

impl PartialOrd for Number {
    #[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Number::Float(a), Number::Float(b)) => a.partial_cmp(b),
            (Number::Integer(a), Number::Integer(b)) => a.partial_cmp(b),
            (Number::Float(a), Number::Integer(b)) => {
                if *b > (f64::MAX as i128) {
                    return Some(Ordering::Less);
                }

                if *b < (f64::MIN as i128) {
                    return Some(Ordering::Greater);
                }

                a.partial_cmp(&(*b as f64))
            }
            (Number::Integer(a), Number::Float(b)) => {
                if *a > (f64::MAX as i128) {
                    return Some(Ordering::Greater);
                }

                if *a < (f64::MIN as i128) {
                    return Some(Ordering::Less);
                }

                (*a as f64).partial_cmp(b)
            }
        }
    }
}

impl From<Number> for Ipld {
    fn from(number: Number) -> Self {
        match number {
            Number::Float(f) => Ipld::Float(f),
            Number::Integer(i) => Ipld::Integer(i),
        }
    }
}

impl TryFrom<Ipld> for Number {
    type Error = NotANumber;

    fn try_from(ipld: Ipld) -> Result<Self, Self::Error> {
        match ipld {
            Ipld::Integer(i) => Ok(Number::Integer(i)),
            Ipld::Float(f) => Ok(Number::Float(f)),
            Ipld::Null
            | Ipld::Bool(_)
            | Ipld::String(_)
            | Ipld::Bytes(_)
            | Ipld::Map(_)
            | Ipld::List(_)
            | Ipld::Link(_) => Err(NotANumber(ipld)),
        }
    }
}

/// Error type for [`Number::try_from`]
#[derive(Debug, Clone, PartialEq, Error)]
#[error("Expected Ipld numeric, got: {0:?}")]
pub struct NotANumber(Ipld);

impl From<i128> for Number {
    fn from(i: i128) -> Number {
        Number::Integer(i)
    }
}

impl From<f64> for Number {
    fn from(f: f64) -> Number {
        Number::Float(f)
    }
}

#[cfg(test)]
mod tests {
    use super::Number;

    #[test]
    fn dag_cbor_keeps_numeric_types() -> testresult::TestResult {
        for bound in [
            Number::Integer(-1),
            Number::Integer(5_000_000),
            Number::Integer(9_007_199_254_740_993),
            Number::Float(5_000_000.0),
            Number::Float(0.5),
        ] {
            let bytes = serde_ipld_dagcbor::to_vec(&bound)?;
            let decoded: Number = serde_ipld_dagcbor::from_slice(&bytes)?;
            assert_eq!(decoded, bound);
            assert_eq!(serde_ipld_dagcbor::to_vec(&decoded)?, bytes);
        }
        Ok(())
    }
}
