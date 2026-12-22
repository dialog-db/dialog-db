//! How a number matches: the one definition every site asks (#1174, #1145).
//!
//! - A number another read bound ([`Asked::Bound`]): a row matches when the
//!   number the row's type reads is that same number, exactly.
//! - A number written out ([`Asked::Written`]): a row matches when the stored
//!   number is that same number, exactly, whatever type reads the row. A rule
//!   body holds a constant without the claim's type, so no type can read it.
//!
//! [`Asked::met_by`] is the definition, and each path that meets a row with a
//! number asks it. [`Asked::reach`] is where a scan looks: a range of stored
//! numbers holding every one that matches and maybe others, so it narrows a
//! scan and never decides a match.

use crate::Value;
use crate::type_system::{Primitive, Type as Kind};
use dialog_corpus::ValueDataType;

/// The number a row is met with, and how the row is read to meet it.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Asked<'a> {
    /// A number another read bound, met by the number the row's type reads;
    /// `None` is a read of no type, which reads every number as it is.
    Bound(&'a Value, Option<&'a Kind>),
    /// A number written out, met by the number stored.
    Written(&'a Value),
}

/// Where a scan looks for the stored numbers an [`Asked`] is met by.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Reach {
    /// At the number asked for, and nowhere else.
    Point,
    /// Between two numbers, each with whether it is in the range, and `None`
    /// where the range has no end.
    Range {
        lower: Option<(Value, bool)>,
        upper: Option<(Value, bool)>,
    },
}

impl Asked<'_> {
    /// Whether a row holding `stored` matches.
    pub(crate) fn met_by(self, stored: &Value) -> bool {
        match self {
            // A decimal written with its places is read through them
            // ([`Value::reads_as`]), every other number as it is.
            Asked::Written(written) => stored.reads_as(written),
            Asked::Bound(bound, None) => stored.same_number(bound),
            // A type that holds the value reads it as it is: compared in
            // place, with no copy to view.
            Asked::Bound(bound, Some(kind @ Kind::Primitive(_))) if kind.admits(stored) => {
                stored.same_number(bound)
            }
            Asked::Bound(bound, Some(kind)) => kind
                .view(stored.clone())
                .is_some_and(|read| read.same_number(bound)),
        }
    }

    /// Where the stored numbers that match lie: every one of them is within,
    /// and a number within need not match.
    pub(crate) fn reach(self) -> Reach {
        let Asked::Bound(bound, Some(kind)) = self else {
            return Reach::Point;
        };
        if !bound.data_type().is_number() || !reads_several(kind) {
            return Reach::Point;
        }
        if let Some(places) = decimal_places(kind) {
            return match above_places(bound, places) {
                Some(above) => Reach::Range {
                    lower: Some((bound.clone(), true)),
                    upper: Some((above, false)),
                },
                None => Reach::Point,
            };
        }
        let members = kind.primitive_part();
        let whole = members.contains(ValueDataType::UnsignedInt)
            || members.contains(ValueDataType::SignedInt);
        let near = members
            .contains(ValueDataType::Float)
            .then(|| neighbours(bound))
            .flatten();
        let above = whole.then(|| following(bound)).flatten();
        match (near, whole) {
            (None, false) => Reach::Point,
            // A whole type reads a number down to the whole one below it.
            (None, true) => Reach::Range {
                lower: Some((bound.clone(), true)),
                upper: above.map(|above| (above, false)),
            },
            // A float reads a number as the float nearest it, so between
            // the floats on either side.
            (Some((lower, upper)), false) => Reach::Range { lower, upper },
            // A type of both reads a number either way.
            (Some((lower, upper)), true) => Reach::Range {
                lower,
                upper: match (upper, above) {
                    (Some((near, _)), Some(above)) => Some(
                        if near.cmp_number(&above).is_some_and(|order| order.is_gt()) {
                            (near, true)
                        } else {
                            (above, true)
                        },
                    ),
                    _ => None,
                },
            },
        }
    }
}

/// Whether `kind` reads some stored numbers as one number: a whole type and
/// `decimal:N` read a number down, a float reads it as its nearest. Only a
/// type holding every number type, with no view, reads each as it is.
pub(crate) fn reads_several(kind: &Kind) -> bool {
    let members = kind.primitive_part();
    let numbers = members.intersect(Primitive::NUMBERS);
    let viewed = kind
        .refinement()
        .is_some_and(|refinement| !refinement.views.is_empty());
    numbers.is_some_and(|numbers| {
        viewed
            || (numbers != Primitive::NUMBERS && numbers != Primitive::from(ValueDataType::Decimal))
    })
}

/// The places `kind` reads a number down to, where it is a `decimal:N`.
fn decimal_places(kind: &Kind) -> Option<u32> {
    kind.refinement()?.views.iter().find_map(|view| match view {
        ValueDataType::DecimalPlaces(places) => Some(places),
        _ => None,
    })
}

/// `number` and one unit of its last of `places`: the first number read
/// down to another. `None` for a number no decimal holds, which no decimal
/// type reads.
fn above_places(number: &Value, places: u32) -> Option<Value> {
    let unit = format!("0.{}1", "0".repeat(places.checked_sub(1)? as usize));
    let above = number.number()?.decimal_add(&unit.parse().ok()?).ok()?;
    Value::decimal(above).ok()
}

/// An end of a range: the number, and whether the range holds it.
type End = Option<(Value, bool)>;

/// The floats on either side of the float nearest `number`, each `None`
/// where the range has no end: a number past the greatest float reads as
/// infinity. `None` for no number.
fn neighbours(number: &Value) -> Option<(End, End)> {
    let Some(Value::Float(near)) = number.clone().viewed_as(ValueDataType::Float) else {
        return None;
    };
    if near.is_nan() {
        return None;
    }
    let end = |float: f64| float.is_finite().then_some((Value::Float(float), true));
    Some((end(near.next_down()), end(near.next_up())))
}

/// The whole number after `number`, `None` where no whole type holds one.
/// A number with a fraction is read by no whole type, and is its own end.
fn following(number: &Value) -> Option<Value> {
    match number {
        Value::UnsignedInt(natural) => natural.checked_add(1).map(Value::UnsignedInt),
        Value::SignedInt(integer) => integer.checked_add(1).map(Value::SignedInt),
        number => {
            let whole = number.clone().viewed_as(ValueDataType::SignedInt)?;
            following(&whole)
        }
    }
}
