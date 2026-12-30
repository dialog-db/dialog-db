//! How a number matches: the one definition every site asks (#1174, #1145).
//!
//! - A number another read bound ([`Asked::Bound`]): a row matches when the
//!   number the row's type reads is that same number, exactly.
//! - A number written out ([`Asked::Written`]): a row matches when the stored
//!   number is that same number, exactly, whatever type reads the row. A rule
//!   body holds a constant without the claim's type, so no type can read it.
//!   So notation writes `4` where a claim of `integer` is read as a variable
//!   of that type that is `4`, which is met as a bound number is (#1592), and
//!   only a read of `any` and a rule stored before that hold one here.
//!
//! [`Asked::met_by`] is the definition, and each path that meets a row with a
//! number asks it. [`Asked::reach`] is where a scan looks: a range of stored
//! numbers holding every one that matches and maybe others, so it narrows a
//! scan and never decides a match.

use crate::Value;
use crate::type_system::{Primitive, Type as Kind};
use dialog_corpus::ValueDataType;
use std::borrow::Cow;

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
            || members.contains(ValueDataType::SignedInt)
            // A sized type reads whole numbers whatever types hold them:
            // a float read as a `natural:8` is the whole one below it.
            || kind.sized_view().is_some();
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

/// Whether `value` is a decimal written with its places, which finds every
/// stored number that reads as it through them (R69).
pub(crate) fn by_places(value: &Value) -> bool {
    matches!(value.lens(), ValueDataType::DecimalPlaces(_))
}

/// The places `kind` reads a number down to, where it is a `decimal:N`.
fn decimal_places(kind: &Kind) -> Option<u32> {
    kind.refinement()?.views.iter().find_map(|view| match view {
        ValueDataType::DecimalPlaces(places) => Some(places),
        _ => None,
    })
}

/// Whether a number `kind` reads, read down to the places the decimal
/// `written` has, is the one stored read down to them: `kind` reads each
/// number as it is, or down to the same places.
pub(crate) fn keeps_places(kind: &Kind, written: &Value) -> bool {
    let ValueDataType::DecimalPlaces(places) = written.lens() else {
        return false;
    };
    !reads_several(kind) || decimal_places(kind) == Some(places)
}

/// `number` and one unit of its last of `places`: the first number read
/// down to another. `None` for a number no decimal holds, which no decimal
/// type reads.
fn above_places(number: &Value, places: u32) -> Option<Value> {
    let unit = match places.checked_sub(1) {
        Some(zeros) => format!("0.{}1", "0".repeat(zeros as usize)),
        None => "1".to_string(),
    };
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

/// `value` as `kind` reads it, for a comparison that leaves it as it is:
/// borrowed where that is `value` itself, or `kind` does not read it, and
/// where there is no `kind`.
pub(crate) fn as_read<'a>(kind: Option<&Kind>, value: &'a Value) -> Cow<'a, Value> {
    let Some(kind) = kind else {
        return Cow::Borrowed(value);
    };
    if matches!(kind, Kind::Primitive(_)) && kind.admits(value) {
        return Cow::Borrowed(value);
    }
    match kind.view(value.clone()) {
        Some(read) if read != *value => Cow::Owned(read),
        _ => Cow::Borrowed(value),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use std::cmp::Ordering;

    /// Whether `stored` lies in `reach` of `asked`.
    fn within(reach: &Reach, asked: &Value, stored: &Value) -> bool {
        let Reach::Range { lower, upper } = reach else {
            return stored.same_number(asked);
        };
        let holds = |end: &Option<(Value, bool)>, outside: Ordering| {
            end.as_ref().is_none_or(|(end, included)| {
                let order = stored.cmp_number(end).expect("two numbers");
                order != outside && (*included || order.is_ne())
            })
        };
        holds(lower, Ordering::Less) && holds(upper, Ordering::Greater)
    }

    /// Every stored number a type reads as the number asked for lies in the
    /// reach of the scan for it, or the scan would lose the row.
    #[dialog_common::test]
    fn it_reaches_every_number_that_matches() {
        let decimal = |text: &str| Value::Decimal(text.parse().expect("a decimal"));
        let mut numbers = vec![
            Value::UnsignedInt(u64::MAX.into()),
            Value::SignedInt(i64::MIN.into()),
            Value::Float(f64::MAX),
            Value::Float(f64::MIN_POSITIVE),
            Value::Float(1e300),
            Value::Float(16777217.0),
            decimal("9007199254740992.5"),
            decimal("0.10000000000000000001"),
        ];
        for whole in [0_i64, 1, 2, 16777216, 1 << 53, (1 << 53) + 1] {
            numbers.push(Value::UnsignedInt(whole as u128));
            numbers.push(Value::SignedInt(-(whole as i128)));
        }
        for fraction in [
            1e-46, 1e-45, 1e-9, 0.004, 0.005, 0.1, 0.49, 0.5, 0.99, 1.00000001, 1.5, 2.5,
        ] {
            numbers.push(Value::Float(fraction));
            numbers.push(Value::Float(-fraction));
        }
        for text in ["0.004", "0.005", "0.1", "0.5", "0.95", "1.05", "1.5"] {
            numbers.push(decimal(text));
            numbers.push(decimal(&format!("-{text}")));
        }
        let mut missed = Vec::new();
        // A sized type reads whole numbers whichever type holds them, where a
        // formula narrowed the read to the type it computes in.
        let sized = |held: Primitive| {
            let views: Kind = serde_json::from_value(serde_json::json!({
                "type": { "decimal": {}, "float": {}, "int": {}, "uint": {} },
                "views": ["natural:8"]
            }))
            .expect("a sized type");
            views.intersect(&Kind::Primitive(held)).expect("numbers")
        };
        let kinds = [
            ValueDataType::UnsignedInt,
            ValueDataType::SignedInt,
            ValueDataType::Float,
            ValueDataType::Decimal,
            ValueDataType::DecimalPlaces(0),
            ValueDataType::DecimalPlaces(1),
            ValueDataType::DecimalPlaces(2),
        ]
        .map(Kind::from)
        .into_iter()
        .chain([
            sized(Primitive::NUMBERS),
            sized(ValueDataType::Float.into()),
            sized(ValueDataType::UnsignedInt.into()),
        ]);
        for kind in kinds {
            for asked in &numbers {
                let bound = Asked::Bound(asked, Some(&kind));
                let reach = bound.reach();
                for stored in &numbers {
                    if bound.met_by(stored) && !within(&reach, asked, stored) {
                        missed.push(format!("{kind:?}: {asked:?} misses {stored:?}"));
                    }
                }
            }
        }
        assert!(missed.is_empty(), "{} missed: {missed:#?}", missed.len());
    }
}
