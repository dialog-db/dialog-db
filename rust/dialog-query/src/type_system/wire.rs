//! The spelling of a [`Type`]: what a `/query` request body carries, and
//! what a stored rule body, and so a rule's identity, holds.
//!
//! [`Type`] is a bitset (`Primitive`) optionally narrowed by a
//! [`Refinement`], and its derived serde form wrote both: a
//! `{"bits": 2}` field whose meaning depends on which bit this build
//! gives each type, and a positional `[set, refinement]` tuple. A rule
//! stored that way meant something else, and had another identity, as
//! soon as the bits were reordered or extended. This module is the
//! stable form instead: named variants, named constraints, and nothing
//! whose spelling changes when a `ValueType` is added or a bit moves.
//! [`Type`]'s own `Serialize` writes it, so every place a type reaches
//! a stored body (a typed variable, the `type` constraint) writes it.
//!
//! ```json
//! {"type": {"symbol": {}},
//!  "domain": {"is": "todo.list"},
//!  "name": {"case": "position"}}
//! ```
//!
//! Two container conventions run through it, and they are not
//! interchangeable:
//!
//! - An **object is a union** where entries are alternatives of one
//!   kind. `type` is the case: a value matching any present key is
//!   admitted, and intersecting two sets keeps the shared keys —
//!   which is what `Primitive::intersect` does to the bits. dag-cbor
//!   writes a map's keys sorted, so a set has one spelling whatever
//!   order its members are listed in.
//! - An **array is an intersection** where entries are independent
//!   obligations. `as` (conformance) is the case: every listed
//!   concept must hold. It is written sorted by concept, and `views`
//!   in the fixed order of [`Views`](super::Views)' table of sized number
//!   types, which names them and holds no bit.
//! - A **record of fixed slots** is neither. The constraint object
//!   itself is one: each slot appears at most once, and two
//!   constraints on one slot merge rather than accumulate.
//!
//! Every refinement has a slot: a prefix is `domain` when it ends at the
//! name boundary and `starts-with` otherwise, a name shape is `name`,
//! sized number types are `views`, conformance is `as`, a listing is
//! `among`, an object keyed by the entities it lists, the records it
//! states are `records`, each a list of `[key, type]`, and an interval
//! is its bounds, `>=`/`>` and `<=`/`<`, each the literal it came from.
//! A literal is written bare when a bare JSON value reads back as that
//! very value (a natural, a negative integer, a float, text, a boolean)
//! and otherwise tagged by the entity naming its type, as a rule body
//! writes a constant (`{"symbol:": "todo.list/name"}`,
//! `{"integer:": 3}`), so an interval over symbols, entities or
//! non-negative integers reads back as it was.
//!
//! Two readers:
//!
//! - [`decode`] reads a `/query` request: missing `type` admits anything,
//!   and each constraint narrows the set as it would narrow a variable
//!   (a prefix keeps only the textual types).
//! - [`Type`]'s `Deserialize` reads what was written, exactly: the set
//!   as named and each slot as the refinement it spells, so a stored
//!   body read and written again is the same bytes, and the rule keeps
//!   its identity.
//!
//! Both still read the legacy derived `{"primitive": …}` /
//! `{"refined": …}` forms, which a rule body a release before named
//! types stored holds. Only the named form is ever written.

use dialog_common::Arrange as _;
use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value as Json};
use std::collections::BTreeSet;
use std::error::Error as StdError;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::Arc;

use crate::corpus::{Entity, Type as ValueType, Value, encode_value_owned};
use crate::formula::number::Numeric;
use crate::rule::body;

use super::{
    Among, ConceptRef, Interval, IntervalBound, NameShape, Primitive, Refinement, Type, ValueShape,
    Views,
};

/// The wire name for each admissible type, and the `Primitive` bit it
/// denotes. `option` has no `ValueType`: it is the synthetic absence
/// atom, and a set containing it alongside others marks the variable
/// optional.
const VARIANTS: [(&str, Option<ValueType>); 14] = [
    ("bytes", Some(ValueType::Bytes)),
    ("entity", Some(ValueType::Entity)),
    ("boolean", Some(ValueType::Boolean)),
    ("text", Some(ValueType::String)),
    ("uint", Some(ValueType::UnsignedInt)),
    ("int", Some(ValueType::SignedInt)),
    ("float", Some(ValueType::Float)),
    ("decimal", Some(ValueType::Decimal)),
    ("record", Some(ValueType::Record)),
    ("map", Some(ValueType::Map)),
    ("tuple", Some(ValueType::Tuple)),
    ("list", Some(ValueType::List)),
    ("symbol", Some(ValueType::Symbol)),
    ("option", None),
];

/// The wire name for a `ValueType`.
fn variant_name(value_type: ValueType) -> &'static str {
    VARIANTS
        .iter()
        .find_map(|(name, vt)| (*vt == Some(value_type)).then_some(*name))
        .expect("every ValueType has a wire name")
}

/// The type as a release before named types wrote it: the derived serde
/// of the lattice, read and never written.
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Legacy {
    Primitive(Primitive),
    Refined(Primitive, Refinement),
}

/// A legacy type is read as this release builds it: a bound at the
/// infinity that ends its side, which that release wrote and which bounds
/// nothing, is dropped (see [`Type::with_interval`]), so `int <= inf` is
/// read as `int` and has `int`'s spelling and identity.
impl From<Legacy> for Type {
    fn from(legacy: Legacy) -> Self {
        match legacy {
            Legacy::Primitive(primitive) => Type::Primitive(primitive),
            Legacy::Refined(primitive, refinement) => {
                Type::Refined(primitive, refinement).without_unbounding()
            }
        }
    }
}

/// Whether `map` is the legacy derived spelling.
fn is_legacy(map: &Map<String, Json>) -> bool {
    map.contains_key("primitive") || map.contains_key("refined")
}

/// Why a constraint object could not be read.
#[derive(Debug, PartialEq, Eq)]
pub enum WireError {
    /// A `type` key that names no known variant.
    UnknownVariant(String),
    /// A constraint slot that is not one of the known ones.
    UnknownSlot(String),
    /// A slot's value had the wrong JSON shape.
    Malformed(&'static str),
    /// An order bound (`>=`, `>`, `<=` or `<`) that does not read as a
    /// value, and why.
    Bound {
        /// The bound's slot.
        slot: String,
        /// What is wrong with it.
        reason: String,
    },
    /// The constraint narrowed the admissible set to nothing — e.g. a
    /// prefix on a boolean, or conformance on a non-entity.
    Uninhabited(&'static str),
}

impl Display for WireError {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::UnknownVariant(name) => {
                write!(f, "unknown type variant {name:?}")
            }
            Self::UnknownSlot(name) => write!(f, "unknown constraint {name:?}"),
            Self::Malformed(what) => write!(f, "malformed {what}"),
            Self::Bound { slot, reason } => {
                write!(f, "the bound `{slot}` of a type does not read: {reason}")
            }
            Self::Uninhabited(what) => {
                write!(f, "{what} leaves no admissible type")
            }
        }
    }
}

impl StdError for WireError {}

/// A [`Type`] in its wire form, read as a `/query` request reads it:
/// `serialize` writes the named shape, `deserialize` reads it with
/// [`decode`], and the legacy derived shape alike.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wire(pub Type);

impl Serialize for Wire {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Wire {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let json = Json::deserialize(deserializer)?;
        decode(&json).map(Wire).map_err(DeError::custom)
    }
}

/// A type is written by its names, the spelling [`encode`] gives, never
/// by the lattice's bits.
impl Serialize for Type {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        encode(self).serialize(serializer)
    }
}

/// A type is read as it was written: the named spelling exactly (see
/// [`read`]), or the legacy derived one a release before named types
/// stored. Within a rule body read strictly, a key the legacy spelling
/// does not know refuses the body, as anywhere else in it.
impl<'de> Deserialize<'de> for Type {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let json = Json::deserialize(deserializer)?;
        match &json {
            Json::Object(map) if is_legacy(map) => body::from_value::<Legacy>(json)
                .map(Type::from)
                .map_err(DeError::custom),
            _ => read(&json).map_err(DeError::custom),
        }
    }
}

/// Write a [`Type`] as the named wire form. A record the type states is
/// written; the shapes a rule's premises take a value apart by are said by
/// those premises, and are not.
pub fn encode(kind: &Type) -> Json {
    let mut out = Map::new();
    out.insert("type".into(), encode_set(kind.primitive_part()));
    if let Some(refinement) = kind.refinement() {
        encode_refinement(kind.primitive_part(), refinement, &mut out);
    }
    Json::Object(out)
}

/// The `type` set: one key per admitted variant, each valued by an
/// (empty, for now) parameter record.
fn encode_set(primitive: Primitive) -> Json {
    let mut set = Map::new();
    for value_type in primitive.iter() {
        set.insert(variant_name(value_type).into(), Json::Object(Map::new()));
    }
    if primitive.contains_nothing() {
        set.insert("option".into(), Json::Object(Map::new()));
    }
    Json::Object(set)
}

/// The constraint slots, written beside `type`.
fn encode_refinement(primitive: Primitive, refinement: &Refinement, out: &mut Map<String, Json>) {
    if let Some(prefix) = &refinement.prefix {
        // A prefix that ends at the name boundary IS a domain, and
        // saying so structurally is what keeps the trailing separator
        // from being something a writer has to remember: omit it and
        // the scan silently degrades from a range narrowing to a
        // per-row filter.
        match as_domain(prefix) {
            Some(domain) => {
                let mut slot = Map::new();
                slot.insert("is".into(), Json::String(domain.into()));
                out.insert("domain".into(), Json::Object(slot));
            }
            None => {
                out.insert("starts-with".into(), Json::String(prefix.clone()));
            }
        }
    }
    if let Some(shape) = refinement.name_shape {
        let case = match shape {
            NameShape::Position => "position",
            NameShape::Symbol => "symbol",
        };
        let mut slot = Map::new();
        slot.insert("case".into(), Json::String(case.into()));
        out.insert("name".into(), Json::Object(slot));
    }
    if !refinement.views.is_empty() {
        let views = refinement
            .views
            .iter()
            .map(|view| Json::String(view.uri().into()))
            .collect();
        out.insert("views".into(), Json::Array(views));
    }
    if let Some(Among::Entities(listed)) = refinement.among.as_deref() {
        let listed = listed
            .iter()
            .map(|entity| (entity.to_string(), Json::Object(Map::new())))
            .collect();
        out.insert("among".into(), Json::Object(listed));
    }
    if let Some(Among::Shapes(shapes)) = refinement.among.as_deref() {
        let mut records: Vec<Json> = shapes
            .iter()
            .filter(|shape| !shape.stated().is_empty())
            .map(|shape| encode_record(shape))
            .collect();
        // By what is written, so that the order says nothing of how a shape
        // is told from another here.
        records.arrange_by_key(Json::to_string);
        if !records.is_empty() {
            out.insert("records".into(), Json::Array(records));
        }
    }
    if !refinement.conforms.is_empty() {
        let targets = refinement
            .conforms
            .iter()
            .map(|concept| {
                let mut entry = Map::new();
                entry.insert(concept.0.clone(), Json::Object(Map::new()));
                Json::Object(entry)
            })
            .collect();
        out.insert("as".into(), Json::Array(targets));
    }
    if let Some(interval) = &refinement.interval {
        // Bounds are stored order-preservingly encoded under the
        // literal's own type; decode back to the value that was
        // written so the wire carries `>=: 5`, not a byte array. A
        // number past 64 bits is written as its decimal digits (see
        // `value_to_json`). Only a float that is not finite has no
        // spelling; a rule holding one is refused when it compiles (see
        // [`unspellable`]), so no stored body leaves one out. Integer
        // bounds are written in one integer type (see [`one_integer`]).
        let mut values: Vec<Value> = Vec::with_capacity(2);
        let mut keys: Vec<&str> = Vec::with_capacity(2);
        for (side, inclusive, strict) in
            [(&interval.lower, ">=", ">"), (&interval.upper, "<=", "<")]
        {
            if let Some(bound) = side
                && let Some(value) = bound.value()
            {
                values.push(value);
                keys.push(if bound.inclusive { inclusive } else { strict });
            }
        }
        one_number(primitive, &mut values);
        one_integer(&mut values);
        one_float(&mut values);
        for (value, key) in values.iter().zip(keys) {
            if let Some(literal) = value_to_json(value) {
                out.insert(key.into(), literal);
            }
        }
    }
}

/// Numeric bounds in the one kind of number `primitive` reads them as: a
/// numeric comparison adapts its literal to each row's type, so `>=: 5`
/// and `>=: 5.0` are one bound, as they are one number in a rule's
/// identity, and they have one spelling. A type with an integer member
/// has whole bounds written as integers; a type whose only number is the
/// float has integer bounds written as floats. Bounds that are not all
/// whole, or that the other kind does not hold exactly, are left as they
/// are, as are bounds of a type with no number.
fn one_number(primitive: Primitive, bounds: &mut [Value]) {
    /// The largest integer every float of its magnitude holds exactly.
    const EXACT: f64 = 9_007_199_254_740_992.0;
    let integers =
        primitive.contains(ValueType::UnsignedInt) || primitive.contains(ValueType::SignedInt);
    if integers {
        if !bounds.iter().all(
            |bound| matches!(bound, Value::Float(float) if float.fract() == 0.0 && float.abs() <= EXACT),
        ) {
            return;
        }
        for bound in bounds.iter_mut() {
            if let Value::Float(float) = *bound {
                *bound = if float >= 0.0 {
                    Value::UnsignedInt(float as u128)
                } else {
                    Value::SignedInt(float as i128)
                };
            }
        }
    } else if primitive.contains(ValueType::Float) {
        let exact = EXACT as u128;
        if !bounds.iter().all(|bound| match bound {
            Value::UnsignedInt(natural) => *natural <= exact,
            Value::SignedInt(integer) => integer.unsigned_abs() <= exact,
            _ => false,
        }) {
            return;
        }
        for bound in bounds.iter_mut() {
            *bound = match *bound {
                Value::UnsignedInt(natural) => Value::Float(natural as f64),
                Value::SignedInt(integer) => Value::Float(integer as f64),
                ref other => other.clone(),
            };
        }
    }
}

/// Integer bounds in the one integer type their values take: a natural
/// where none is negative, as a bare number reads, and an integer where
/// one is. A numeric comparison adapts its literal to each row's type,
/// so the type a bound was tagged with says nothing, and `>=: 5` and
/// `>=: {"integer:": 5}` are one bound with one spelling, as are a wide
/// bound's digits tagged `natural:` and `integer:`. Bounds that are not
/// all integers, or that no one integer type holds, are left as they are.
fn one_integer(bounds: &mut [Value]) {
    let mut negative = false;
    for bound in bounds.iter() {
        match bound {
            Value::SignedInt(integer) if *integer < 0 => negative = true,
            Value::UnsignedInt(_) | Value::SignedInt(_) => {}
            _ => return,
        }
    }
    let mut converted = Vec::with_capacity(bounds.len());
    for bound in bounds.iter() {
        converted.push(match *bound {
            Value::UnsignedInt(natural) if negative => match i128::try_from(natural) {
                Ok(integer) => Value::SignedInt(integer),
                Err(_) => return,
            },
            Value::SignedInt(integer) if !negative => match u128::try_from(integer) {
                Ok(natural) => Value::UnsignedInt(natural),
                Err(_) => return,
            },
            ref other => other.clone(),
        });
    }
    for (bound, converted) in bounds.iter_mut().zip(converted) {
        *bound = converted;
    }
}

/// Whole bounds beside a fractional one as floats, where a float is each of
/// them exactly: a body holds two bounds of one type.
fn one_float(bounds: &mut [Value]) {
    if !bounds.iter().any(|bound| matches!(bound, Value::Float(_))) {
        return;
    }
    for bound in bounds.iter_mut() {
        if let Some(float) = Numeric::try_from(bound.clone())
            .ok()
            .and_then(|number| number.instantiate(ValueType::Float))
        {
            *bound = Value::from(float);
        }
    }
}

/// Why two bounds of different types are not one interval: an interval
/// orders by the one type its bounds share, and integers are of one once
/// [`one_integer`] has done what it can.
fn apart(first: &Value, second: &Value) -> String {
    let spelled =
        |value: &Value| value_to_json(value).map_or_else(|| "?".into(), |json| json.to_string());
    let integer = |value: &Value| matches!(value, Value::UnsignedInt(_) | Value::SignedInt(_));
    let (one, other) = (spelled(first), spelled(second));
    if integer(first) && integer(second) {
        format!(
            "{one} and {other} are integers no one integer type holds: a natural past the \
             greatest integer beside a negative one"
        )
    } else if (integer(first) && matches!(second, Value::Float(_)))
        || (matches!(first, Value::Float(_)) && integer(second))
    {
        format!(
            "{one} and {other} are a float and an integer, and an interval's bounds are of one \
             type: write both as floats"
        )
    } else {
        format!(
            "{one} is {} and {other} is {}, and an interval's bounds are of one type",
            first.data_type().uri(),
            second.data_type().uri()
        )
    }
}

/// The bounds of `kind`'s interval as a phrase, when they are bounds the
/// check reads and no value of `kind` lies within them: a type of numbers
/// only, admitting no absence, whose integer lower bound is past the upper
/// one, or a type of naturals only bounded below zero. The interval is
/// advisory, so such a type would otherwise admit every value of its
/// members. A rule holding one is refused when it compiles.
///
/// The bounds are read as written and as the body writes them
/// ([`one_number`], then [`one_integer`]), and the type is refused when
/// either leaves no value. As the body writes them, so a rule compiles
/// only when the body it stores reads back: `{uint} < 0.0` is the body
/// `{uint} < 0`, and is refused as that is. As written, so a rule refused
/// before bounds had one spelling still is: `{float} >= 5 <= 3`, whose
/// body would write float bounds this check does not order.
///
/// This is not a complete test of whether a value lies within the bounds:
/// bounds that leave none only for the type's step or range (a natural
/// more than 5 and less than 6), a fractional float bound on integers, and
/// float or text bounds out of order are not read, and such a type is
/// kept.
pub(crate) fn uninhabited(kind: &Type) -> Option<String> {
    let interval = kind.refinement()?.interval.as_ref()?;
    let mut bounds = Vec::with_capacity(2);
    let mut slots = Vec::with_capacity(2);
    for (bound, lower) in [(&interval.lower, true), (&interval.upper, false)] {
        let Some(bound) = bound else { continue };
        let value = bound.value()?;
        bounds.push(value);
        slots.push(match (lower, bound.inclusive) {
            (true, true) => ">=",
            (true, false) => ">",
            (false, true) => "<=",
            (false, false) => "<",
        });
    }
    let primitive = kind.primitive_part();
    if let Some(why) = empty(primitive, &bounds, &slots) {
        return Some(why);
    }
    one_number(primitive, &mut bounds);
    one_integer(&mut bounds);
    empty(primitive, &bounds, &slots)
}

/// The integer bounds `bounds`, under `slots`, as a phrase, when no value
/// of `primitive` lies between them: a lower bound past the upper one, or
/// naturals bounded below zero. Only a type whose every member is a
/// number is emptied so: an interval holds back no value of another
/// member, a text or a boolean, which the type still has, and a type that
/// admits absence still admits a missing value. Bounds that are not
/// integers are left to the comparison.
fn empty(primitive: Primitive, bounds: &[Value], slots: &[&str]) -> Option<String> {
    if primitive.contains_nothing() {
        return None;
    }
    let members = primitive.required();
    if members.intersect(Primitive::NUMERIC) != Some(members) {
        return None;
    }
    let side = |lower: bool| {
        bounds
            .iter()
            .zip(slots)
            .find(|(_, slot)| slot.starts_with('>') == lower)
            .map(|(value, slot)| (value, *slot))
    };
    let spelled = |(value, slot): (&Value, &str)| {
        format!(
            "{slot} {}",
            value_to_json(value).map_or_else(|| "?".into(), |json| json.to_string())
        )
    };
    let (lower, upper) = (side(true), side(false));
    // A bound at the infinity at the far end of its side (`> inf`,
    // `>= inf`, `< -inf`, `<= -inf`): no number lies past an infinity,
    // and only a float is one, so the type is empty when the bound is
    // strict or no member is a float. A float type bounded `>= inf`
    // admits that infinity alone, a value, and is not empty; it has no
    // spelling, and [`unspellable`] refuses it.
    let float = members.contains(ValueType::Float);
    for (bound, lower) in [(lower, true), (upper, false)] {
        if let Some((Value::Float(infinity), slot)) = bound
            && infinity.is_infinite()
            && infinity.is_sign_negative() != lower
            && (!slot.ends_with('=') || !float)
        {
            let why = if !slot.ends_with('=') {
                "no number lies past an infinity"
            } else {
                "no integer is infinite"
            };
            return Some(format!("{slot} {infinity}: {why}"));
        }
    }
    if let (Some(low), Some(high)) = (lower, upper) {
        let order = match (low.0, high.0) {
            (Value::UnsignedInt(low), Value::UnsignedInt(high)) => Some(low.cmp(high)),
            (Value::SignedInt(low), Value::SignedInt(high)) => Some(low.cmp(high)),
            _ => None,
        };
        let inclusive = low.1 == ">=" && high.1 == "<=";
        if order.is_some_and(|order| order.is_gt() || (order.is_eq() && !inclusive)) {
            return Some(format!("between {} and {}", spelled(low), spelled(high)));
        }
    }
    let naturals = members == Primitive::from(ValueType::UnsignedInt);
    if naturals && let Some(high) = upper {
        let below = match high.0 {
            Value::SignedInt(bound) => *bound < 0,
            Value::UnsignedInt(0) => high.1 == "<",
            _ => false,
        };
        if below {
            return Some(format!("{}: a natural is never below zero", spelled(high)));
        }
    }
    None
}

/// The domain a prefix names, when it ends at the name boundary.
fn as_domain(prefix: &str) -> Option<&str> {
    prefix
        .strip_suffix('/')
        .filter(|domain| !domain.is_empty() && !domain.contains('/'))
}

/// A bound literal as JSON: bare where a bare value reads back as this
/// one, and otherwise tagged by the entity naming its type, as a rule
/// body writes a constant. An integer past 64 bits, which no number in a
/// body holds, is tagged with its decimal digits as text
/// (`{"natural:": "1180591620717411303424"}`), a spelling no narrower
/// integer has. `None` when it has no JSON spelling: a float that is not
/// finite.
fn value_to_json(value: &Value) -> Option<Json> {
    if let Some(digits) = wide_digits(value) {
        let mut tagged = Map::new();
        tagged.insert(value.data_type().uri().into(), Json::String(digits));
        return Some(Json::Object(tagged));
    }
    let bare = serde_json::to_value(value.untagged()).ok()?;
    if json_to_value(&bare).is_ok_and(|read| read == *value) {
        return Some(bare);
    }
    let mut tagged = Map::new();
    tagged.insert(value.data_type().uri().into(), bare);
    Some(Json::Object(tagged))
}

/// A record a type states: each member a pair of its key and its type, in
/// the order a map holds the keys.
fn encode_record(shape: &ValueShape) -> Json {
    let member = |(key, kind): &(Value, Type)| {
        Json::Array(vec![value_to_json(key).unwrap_or(Json::Null), encode(kind)])
    };
    Json::Array(shape.stated().iter().map(member).collect())
}

/// The records of a `records` slot, every one of which a value is, each a
/// list of `[key, type]` with at least one.
fn decode_records(
    json: &Json,
    member: impl Fn(&Json) -> Result<Type, WireError>,
) -> Result<Arc<Among>, WireError> {
    const MALFORMED: WireError = WireError::Malformed("records: a list of lists of `[key, type]`");
    let records = json.as_array().filter(|records| !records.is_empty());
    let shapes = records.ok_or(MALFORMED)?.iter().map(|record| {
        let members = record.as_array().filter(|members| !members.is_empty());
        let members = members.ok_or(MALFORMED)?.iter().map(|written| {
            let Some([key, kind]) = written.as_array().map(Vec::as_slice) else {
                return Err(MALFORMED);
            };
            Ok((bound_value(key).map_err(|_| MALFORMED)?, member(kind)?))
        });
        let members = members.collect::<Result<Vec<_>, WireError>>()?;
        let shape = ValueShape::record(members).map_err(|_| MALFORMED)?;
        Ok(Arc::new(shape))
    });
    Ok(Arc::new(Among::Shapes(
        shapes.collect::<Result<_, WireError>>()?,
    )))
}

/// The entities of an `among` slot, `{"todo:done": {}}`: each key is an
/// entity as it is written, with nothing beside it.
fn decode_among(json: &Json) -> Result<BTreeSet<Entity>, WireError> {
    let malformed = || WireError::Malformed("among: an object of entities, each `{}`");
    json.as_object()
        .ok_or_else(malformed)?
        .iter()
        .map(|(written, beside)| {
            let entity: Entity = written.parse().map_err(|_| malformed())?;
            let bare = beside.as_object().is_some_and(Map::is_empty);
            if !bare || entity.to_string() != *written {
                return Err(malformed());
            }
            Ok(entity)
        })
        .collect()
}

/// Read a [`Type`] from a `/query` request, in either the named wire
/// form or the legacy derived one. Each constraint narrows the set as it
/// narrows a variable.
pub fn decode(json: &Json) -> Result<Type, WireError> {
    let Json::Object(map) = json else {
        return Err(WireError::Malformed("type: expected an object"));
    };
    // Legacy: the derived `Type` shape, kept readable so a rule
    // written before this module still loads.
    if is_legacy(map) {
        return serde_json::from_value::<Legacy>(json.clone())
            .map(Type::from)
            .map_err(|_| WireError::Malformed("legacy type"));
    }

    let mut kind = match map.get("type") {
        Some(set) => Type::from(decode_set(set)?),
        // No `type` slot: unconstrained, then narrowed by whatever
        // constraints follow.
        None => Type::from(Primitive::ANY),
    };

    for (slot, value) in map {
        kind = match slot.as_str() {
            "type" => continue,
            "domain" => {
                let domain = field(value, "is", "domain")?;
                kind.with_prefix(format!("{domain}/"))
                    .ok_or(WireError::Uninhabited("domain"))?
            }
            "views" => {
                for view in decode_views(value)? {
                    kind = kind
                        .intersect(&Type::from(view))
                        .ok_or(WireError::Uninhabited("views"))?;
                }
                kind
            }
            "name" => kind
                .with_name_shape(decode_shape(value)?)
                .ok_or(WireError::Uninhabited("name"))?,
            "starts-with" => {
                let Json::String(prefix) = value else {
                    return Err(WireError::Malformed("starts-with"));
                };
                kind.with_prefix(prefix.clone())
                    .ok_or(WireError::Uninhabited("starts-with"))?
            }
            "as" => {
                for concept in decode_conformance(value)? {
                    kind = kind
                        .with_conformance(concept)
                        .ok_or(WireError::Uninhabited("as"))?;
                }
                kind
            }
            "among" => kind
                .with_among(decode_among(value)?)
                .ok_or(WireError::Uninhabited("among"))?,
            "records" => kind
                .with_shapes(&decode_records(value, decode)?)
                .ok_or(WireError::Uninhabited("records"))?,
            ">=" | ">" | "<=" | "<" => {
                let bound = bound_value(value).map_err(|reason| WireError::Bound {
                    slot: slot.clone(),
                    reason,
                })?;
                let inclusive = slot == ">=" || slot == "<=";
                let lower = slot.starts_with('>');
                kind.with_interval(&bound, inclusive, lower)
                    .ok_or(WireError::Uninhabited("bound"))?
            }
            other => return Err(WireError::UnknownSlot(other.into())),
        };
    }
    Ok(kind)
}

/// Read a [`Type`] as it was written: the set exactly as named and each
/// slot as exactly the refinement it spells, with nothing narrowed, so a
/// type read and written again has the same spelling. What [`Type`]'s
/// `Deserialize` reads, for the named form.
///
/// A slot it does not know, or a key in a slot or a member's parameter
/// record, is noted as a key the rule body being read does not know
/// (see [`body::unknown`]): a body in a format this release writes is
/// refused for it, by name, as for a key anywhere else in it.
pub fn read(json: &Json) -> Result<Type, WireError> {
    let Json::Object(map) = json else {
        return Err(WireError::Malformed("type: expected an object"));
    };
    let primitive = match map.get("type") {
        Some(set) => read_set(set)?,
        None => Primitive::ANY,
    };
    let mut refinement = Refinement::default();
    let mut lower = None;
    let mut upper = None;
    let mut bounds: Vec<Value> = Vec::with_capacity(2);
    let mut slots: Vec<&str> = Vec::with_capacity(2);
    for (slot, value) in map {
        match slot.as_str() {
            "type" => {}
            "domain" | "starts-with" => {
                if refinement.prefix.is_some() {
                    return Err(WireError::Malformed("a type has one prefix"));
                }
                // A prefix ending at the name boundary is written as the
                // domain it names, and only such a prefix is: a domain
                // holding `/` and a `starts-with` naming a domain are
                // spellings the writer never gives (see [`as_domain`]).
                let prefix = if slot == "domain" {
                    only(value, "is", slot)?;
                    format!("{}/", field(value, "is", "domain")?)
                } else {
                    value
                        .as_str()
                        .ok_or(WireError::Malformed("starts-with"))?
                        .to_string()
                };
                if (slot == "domain") != as_domain(&prefix).is_some() || prefix.is_empty() {
                    return Err(WireError::Malformed(if slot == "domain" {
                        "domain: one name without `/`"
                    } else {
                        "starts-with: a prefix that is no domain"
                    }));
                }
                if !admits(primitive, Primitive::TEXTUAL) {
                    return Err(WireError::Uninhabited(if slot == "domain" {
                        "domain"
                    } else {
                        "starts-with"
                    }));
                }
                refinement.prefix = Some(prefix);
            }
            "name" => {
                only(value, "case", slot)?;
                if !admits(primitive, Primitive::from(ValueType::Symbol)) {
                    return Err(WireError::Uninhabited("name"));
                }
                refinement.name_shape = Some(decode_shape(value)?);
            }
            "views" => refinement.views = decode_views(value)?.into_iter().collect::<Views>(),
            "as" => {
                if !admits(primitive, Primitive::from(ValueType::Entity)) {
                    return Err(WireError::Uninhabited("as"));
                }
                refinement.conforms = read_conformance(value)?.into_iter().collect();
            }
            "among" => {
                let listed = decode_among(value)?;
                if listed.is_empty() || !admits(primitive, Primitive::from(ValueType::Entity)) {
                    return Err(WireError::Uninhabited("among"));
                }
                refinement.among = Some(Arc::new(Among::Entities(listed)));
            }
            "records" => {
                let records = decode_records(value, read)?;
                if refinement.among.is_some() || !admits(primitive, Primitive::from(ValueType::Map))
                {
                    return Err(WireError::Uninhabited("records"));
                }
                refinement.among = Some(records);
            }
            ">=" | ">" | "<=" | "<" => {
                let bound = bound_value(value).map_err(|reason| WireError::Bound {
                    slot: slot.clone(),
                    reason,
                })?;
                if let Some(reason) = unordered(primitive, &bound) {
                    return Err(WireError::Bound {
                        slot: slot.clone(),
                        reason,
                    });
                }
                bounds.push(bound);
                slots.push(slot.as_str());
            }
            other => body::unknown(|| other.to_string()),
        }
    }
    one_integer(&mut bounds);
    if let [first, second] = bounds.as_slice()
        && first.data_type() != second.data_type()
    {
        return Err(WireError::Bound {
            slot: slots[1].to_string(),
            reason: apart(first, second),
        });
    }
    for (literal, slot) in bounds.iter().zip(slots) {
        let bound = IntervalBound {
            value_type: literal.data_type(),
            encoded: encode_value_owned(literal),
            inclusive: slot == ">=" || slot == "<=",
        };
        let side = if slot.starts_with('>') {
            &mut lower
        } else {
            &mut upper
        };
        if side.replace(bound).is_some() {
            return Err(WireError::Malformed("two bounds on one side"));
        }
    }
    if lower.is_some() || upper.is_some() {
        refinement.interval = Some(Box::new(Interval { lower, upper }));
    }
    Ok(if refinement.is_empty() {
        Type::Primitive(primitive)
    } else {
        Type::Refined(primitive, refinement)
    })
}

/// Whether some value `primitive` admits is of a type `allowed` holds.
/// A slot narrowing a type to members it has none of leaves no value,
/// and [`decode`] refuses it for that; no type the query builds carries
/// one, so none is written.
fn admits(primitive: Primitive, allowed: Primitive) -> bool {
    primitive
        .intersect(allowed)
        .is_some_and(|common| !common.required().is_empty())
}

/// Why `bound` bounds no value of `primitive`, when it bounds none: a
/// literal no comparison orders, which [`Type::with_interval`] takes as
/// no bound, or one ordering no member of the type, a number against no
/// number or a text against no text. No type the query builds carries
/// such a bound, so none is written.
fn unordered(primitive: Primitive, bound: &Value) -> Option<String> {
    let value_type = bound.data_type();
    if !Primitive::COMPARABLE.contains(value_type) {
        return Some(format!("a {} orders no value", value_type.uri()));
    }
    // Every number orders against every other, decimals among them, as
    // `Type::with_interval` admits them.
    let ordered = if Primitive::NUMBERS.contains(value_type) {
        Primitive::NUMBERS
    } else {
        Primitive::singleton(value_type)
    };
    (!admits(primitive, ordered)).then(|| {
        format!(
            "no member of the type orders against a {}",
            value_type.uri()
        )
    })
}

/// Read one string field out of a constraint slot.
fn field<'a>(value: &'a Json, key: &str, slot: &'static str) -> Result<&'a str, WireError> {
    value
        .get(key)
        .and_then(Json::as_str)
        .ok_or(WireError::Malformed(slot))
}

/// Note every key of the slot `slot` but `key` as one a body does not
/// know.
fn only(value: &Json, key: &str, slot: &str) -> Result<(), WireError> {
    let Json::Object(entries) = value else {
        return Err(WireError::Malformed("slot: expected an object"));
    };
    for name in entries.keys().filter(|name| *name != key) {
        body::unknown(|| format!("{slot}.{name}"));
    }
    Ok(())
}

/// The name shape a `name` slot spells.
fn decode_shape(value: &Json) -> Result<NameShape, WireError> {
    match field(value, "case", "name")? {
        "position" => Ok(NameShape::Position),
        "symbol" => Ok(NameShape::Symbol),
        _ => Err(WireError::Malformed("name: case")),
    }
}

/// The sized number types a `views` slot lists.
fn decode_views(value: &Json) -> Result<Vec<ValueType>, WireError> {
    let Json::Array(views) = value else {
        return Err(WireError::Malformed("views: expected an array"));
    };
    views
        .iter()
        .map(|view| {
            view.as_str()
                .and_then(ValueType::named)
                .filter(|view| view.is_view())
                .ok_or(WireError::Malformed("views: entry"))
        })
        .collect()
}

/// The concepts an `as` slot lists.
fn decode_conformance(value: &Json) -> Result<Vec<ConceptRef>, WireError> {
    let Json::Array(targets) = value else {
        return Err(WireError::Malformed("as: expected an array"));
    };
    let mut concepts = Vec::new();
    for target in targets {
        let Json::Object(entry) = target else {
            return Err(WireError::Malformed("as: entry"));
        };
        concepts.extend(entry.keys().map(|concept| ConceptRef(concept.clone())));
    }
    Ok(concepts)
}

/// [`decode_conformance`] for [`read`]: each entry names one concept, as
/// the writer writes it, and a key in its parameter record, which no
/// concept has yet, is one a body does not know.
fn read_conformance(value: &Json) -> Result<Vec<ConceptRef>, WireError> {
    let Json::Array(targets) = value else {
        return Err(WireError::Malformed("as: expected an array"));
    };
    let mut concepts = Vec::with_capacity(targets.len());
    for target in targets {
        let Json::Object(entry) = target else {
            return Err(WireError::Malformed("as: entry"));
        };
        let mut entries = entry.iter();
        let (Some((concept, Json::Object(parameters))), None) = (entries.next(), entries.next())
        else {
            return Err(WireError::Malformed("as: an entry names one concept"));
        };
        for key in parameters.keys() {
            body::unknown(|| format!("as.{concept}.{key}"));
        }
        concepts.push(ConceptRef(concept.clone()));
    }
    Ok(concepts)
}

/// Read the `type` set of a `/query` request: an object whose keys are
/// variant names.
fn decode_set(json: &Json) -> Result<Primitive, WireError> {
    let Json::Object(entries) = json else {
        return Err(WireError::Malformed("type: expected an object"));
    };
    let mut primitive = Primitive::EMPTY;
    for name in entries.keys() {
        primitive = primitive.union(member(name)?);
    }
    Ok(primitive)
}

/// [`decode_set`] for [`read`]: a key in a member's parameter record,
/// which no member has yet, is one a body does not know.
fn read_set(json: &Json) -> Result<Primitive, WireError> {
    let Json::Object(entries) = json else {
        return Err(WireError::Malformed("type: expected an object"));
    };
    let mut primitive = Primitive::EMPTY;
    for (name, parameters) in entries {
        // The name first: a key that names no type is refused by name.
        primitive = primitive.union(member(name)?);
        match parameters {
            Json::Object(parameters) => {
                for key in parameters.keys() {
                    body::unknown(|| format!("type.{name}.{key}"));
                }
            }
            _ => return Err(WireError::Malformed("type: a member's parameters")),
        }
    }
    Ok(primitive)
}

/// The set the variant `name` names.
fn member(name: &str) -> Result<Primitive, WireError> {
    let (_, value_type) = VARIANTS
        .iter()
        .find(|(variant, _)| *variant == name)
        .ok_or_else(|| WireError::UnknownVariant(name.to_string()))?;
    Ok(match value_type {
        Some(value_type) => Primitive::from(*value_type),
        None => Primitive::NOTHING,
    })
}

/// The decimal digits of an integer past 64 bits, which a bound is
/// written as; `None` for any other value.
fn wide_digits(value: &Value) -> Option<String> {
    match value {
        Value::UnsignedInt(natural) if u64::try_from(*natural).is_err() => {
            Some(natural.to_string())
        }
        Value::SignedInt(integer) if i64::try_from(*integer).is_err() => Some(integer.to_string()),
        _ => None,
    }
}

/// A bound literal, bare or tagged by the entity naming its type, or an
/// integer past 64 bits tagged with its decimal digits. Digits that do
/// not spell such an integer exactly as it is written are refused, so a
/// bound has one spelling.
///
/// A bound that does not read is refused with what is wrong with it.
fn bound_value(json: &Json) -> Result<Value, String> {
    let tagged = || Value::deserialize(json.clone()).map_err(|error| error.to_string());
    match json {
        Json::Object(entries) if entries.len() == 1 => match entries.iter().next() {
            Some((tag, Json::String(digits))) => {
                let value = match ValueType::named(tag).filter(|named| named.uri() == tag.as_str())
                {
                    Some(ValueType::UnsignedInt) => digits.parse().ok().map(Value::UnsignedInt),
                    Some(ValueType::SignedInt) => digits.parse().ok().map(Value::SignedInt),
                    _ => return tagged(),
                };
                match value {
                    Some(value) if wide_digits(&value).as_deref() == Some(digits.as_str()) => {
                        Ok(value)
                    }
                    _ => Err(format!(
                        "{digits:?} under {tag:?} are not the digits of an integer past 64 bits, \
                         the one integer written as digits"
                    )),
                }
            }
            _ => tagged(),
        },
        Json::Object(_) => Err("a tagged bound has one tag".to_string()),
        bare => json_to_value(bare).map_err(|_| {
            format!("{bare} is no bound: a number, a text, a boolean or a tagged value")
        }),
    }
}

/// Why `kind` has no spelling a body reads back, with the bound it is
/// for, when it has none: a bound that is a float but not a finite one, or
/// two bounds that no one type holds, as `2.5` and an integer past 2^53.
/// A rule holding such a type is refused when it compiles, as a constant
/// no body can carry is. A type built by [`Type::with_interval`] or read
/// from a body holds no infinity at the end of its side, which bounds
/// nothing and is dropped, so what is left is NaN, or an infinity at the
/// far end of a type that [`uninhabited`] does not empty: a float type
/// `>= inf`, which admits that infinity alone, or one that admits
/// absence.
pub(crate) fn unspellable(kind: &Type) -> Option<(Value, &'static str)> {
    let interval = kind.refinement()?.interval.as_ref()?;
    if let (Some(lower), Some(upper)) = (&interval.lower, &interval.upper) {
        let mut bounds = [lower.value()?, upper.value()?];
        one_number(kind.primitive_part(), &mut bounds);
        one_integer(&mut bounds);
        one_float(&mut bounds);
        let [lower, upper] = bounds;
        if lower.data_type() != upper.data_type() {
            return Some((
                upper,
                "a stored rule bounds a type by two values of one type",
            ));
        }
    }
    [&interval.lower, &interval.upper]
        .into_iter()
        .flatten()
        .filter_map(IntervalBound::value)
        .find_map(|value| match value {
            Value::Float(float) if float.is_nan() => Some((value, "a type is not bounded by NaN")),
            Value::Float(float) if float.is_infinite() => {
                Some((value, "a stored rule bounds a type by finite floats"))
            }
            _ => None,
        })
}

/// A bare bound literal from JSON.
fn json_to_value(json: &Json) -> Result<Value, WireError> {
    Ok(match json {
        Json::Number(number) => {
            if let Some(unsigned) = number.as_u64() {
                Value::UnsignedInt(unsigned as u128)
            } else if let Some(signed) = number.as_i64() {
                Value::SignedInt(signed as i128)
            } else if let Some(float) = number.as_f64() {
                Value::Float(float)
            } else {
                return Err(WireError::Malformed("bound: number"));
            }
        }
        Json::Object(o) if o.contains_key("decimal:") => {
            serde_json::from_value(json.clone()).map_err(|_| WireError::Malformed("decimal"))?
        }
        Json::String(text) => Value::String(text.clone()),
        Json::Bool(flag) => Value::Boolean(*flag),
        _ => return Err(WireError::Malformed("bound")),
    })
}

/// `kind` as a release before named types wrote it: the derived serde
/// of the lattice, bits and all.
#[cfg(test)]
pub(crate) fn legacy(kind: &Type) -> Json {
    #[derive(Serialize)]
    #[serde(rename_all = "lowercase")]
    enum Derived<'a> {
        Primitive(&'a Primitive),
        Refined(&'a Primitive, &'a Refinement),
    }
    let derived = match kind {
        Type::Primitive(primitive) => Derived::Primitive(primitive),
        Type::Refined(primitive, refinement) => Derived::Refined(primitive, refinement),
    };
    serde_json::to_value(derived).expect("the derived spelling")
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    fn roundtrip(kind: &Type) -> Type {
        let json = encode(kind);
        decode(&json).unwrap_or_else(|error| panic!("{json} failed to decode: {error}"))
    }

    /// EVERY set of admissible types survives the round trip. This
    /// walks every subset of the wire's variants (16384 of fourteen): a
    /// variant whose wire name were missing or duplicated would show
    /// up here rather than the first time someone queried for it.
    #[dialog_common::test]
    async fn it_round_trips_every_type_set() {
        for bits in 0u16..(1 << VARIANTS.len()) {
            let mut primitive = Primitive::EMPTY;
            for (index, (_, value_type)) in VARIANTS.iter().enumerate() {
                if bits & (1 << index) == 0 {
                    continue;
                }
                primitive = primitive.union(match value_type {
                    Some(value_type) => Primitive::from(*value_type),
                    None => Primitive::NOTHING,
                });
            }
            let kind = Type::from(primitive);
            assert_eq!(
                roundtrip(&kind),
                kind,
                "type set {bits:#012b} did not survive the round trip"
            );
        }
    }

    fn entities(listed: &[&str]) -> Vec<Entity> {
        listed.iter().map(|uri| uri.parse().unwrap()).collect()
    }

    /// A listing is written once, whatever order and however often its
    /// entities were given, and reads back as itself, as a stored type and
    /// as a request.
    #[dialog_common::test]
    fn it_writes_a_listing_whatever_its_order() {
        let listing = |listed: &[&str]| {
            Type::from(Primitive::ALL)
                .with_among(entities(listed))
                .expect("an entity may be listed")
        };
        let kind = listing(&["case:todo", "case:done"]);
        assert_eq!(kind, listing(&["case:done", "case:todo", "case:done"]));
        let written = encode(&kind);
        assert_eq!(
            written,
            serde_json::json!({
                "type": { "entity": {} },
                "among": { "case:done": {}, "case:todo": {} },
            })
        );
        assert_eq!(roundtrip(&kind), kind);
        assert_eq!(serde_json::from_value::<Type>(written).unwrap(), kind);

        let optional = kind.clone().optional();
        assert_eq!(roundtrip(&optional), optional);
        assert!(kind.admits(&Value::Entity("case:done".parse().unwrap())));
        assert!(!kind.admits(&Value::Entity("case:huge".parse().unwrap())));
        assert!(!kind.admits(&Value::String("case:done".into())));
    }

    /// A record is written once, whatever order its members are given in,
    /// and reads back as the type it was by both readers.
    #[dialog_common::test]
    fn it_writes_a_record_whatever_its_order() {
        let text = |text: &str| Value::String(text.into());
        let members = [
            (text("x"), Type::from(ValueType::String)),
            (text("y"), Type::from(ValueType::UnsignedInt).optional()),
        ];
        let record = |members: Vec<(Value, Type)>| {
            Type::from(Primitive::ALL)
                .with_shape(Arc::new(ValueShape::record(members).unwrap()))
                .unwrap()
        };
        let kind = record(members.to_vec());
        assert_eq!(kind, record(members.iter().rev().cloned().collect()));
        let written = encode(&kind);
        assert_eq!(
            written,
            serde_json::json!({
                "type": { "map": {} },
                "records": [[
                    ["x", { "type": { "text": {} } }],
                    ["y", { "type": { "uint": {}, "option": {} } }],
                ]],
            })
        );
        assert_eq!(read(&written), Ok(kind.clone()));
        assert_eq!(decode(&written), Ok(kind));
    }

    /// A record that is none, as a peer may write it, is refused with its
    /// reason, and none of it panics.
    #[dialog_common::test]
    fn it_refuses_records_that_are_none() {
        let text = serde_json::json!({ "type": { "text": {} } });
        for written in [
            serde_json::json!({}),
            serde_json::json!([]),
            serde_json::json!([[]]),
            serde_json::json!([[["x"]]]),
            serde_json::json!([[["x", text, text]]]),
            serde_json::json!([[["x", text], ["x", text]]]),
        ] {
            let kind = serde_json::json!({ "type": { "map": {} }, "records": written });
            for refused in [read(&kind), decode(&kind)] {
                assert!(
                    matches!(refused, Err(WireError::Malformed(_))),
                    "{kind}: {refused:?}"
                );
            }
        }
        let kind = serde_json::json!({ "type": { "text": {} }, "records": [[["x", text]]] });
        assert_eq!(read(&kind), Err(WireError::Uninhabited("records")));
        assert_eq!(decode(&kind), Err(WireError::Uninhabited("records")));
    }

    /// Two listings met are what both list, and none at all where they
    /// share nothing; joined, what either lists. A listing is within one
    /// that lists more, and within the type with none.
    #[dialog_common::test]
    fn it_meets_and_joins_listings() {
        let entity = Type::from(ValueType::Entity);
        let listing = |listed: &[&str]| entity.clone().with_among(entities(listed)).unwrap();
        let (one, other) = (listing(&["c:a", "c:b"]), listing(&["c:b", "c:d"]));
        assert_eq!(one.intersect(&other), Some(listing(&["c:b"])));
        assert_eq!(other.intersect(&one), Some(listing(&["c:b"])));
        assert_eq!(one.intersect(&entity), Some(one.clone()));
        assert_eq!(one.intersect(&listing(&["c:d"])), None);
        assert_eq!(one.union(&other), listing(&["c:a", "c:b", "c:d"]));
        assert_eq!(one.union(&entity), entity);
        assert!(one.includes(&listing(&["c:a"])));
        assert!(!listing(&["c:a"]).includes(&one));
        assert!(entity.includes(&one) && !one.includes(&entity));
        assert_eq!(entity.clone().with_among([]), None);
        assert_eq!(
            Type::from(ValueType::String).with_among(entities(&["c:a"])),
            None
        );
    }

    /// A listing that is not one, as a peer may write it, is refused
    /// where a stored type is read and where a request is, and no part of
    /// it is read as less than it says.
    #[dialog_common::test]
    fn it_refuses_a_listing_that_lists_no_entity() {
        for (written, empty) in [
            (serde_json::json!({}), true),
            (serde_json::json!({ "no entity": {} }), false),
            (serde_json::json!({ "": {} }), false),
            (serde_json::json!({ "case:done": { "more": 1 } }), false),
            (serde_json::json!({ "case:done": 1 }), false),
            (serde_json::json!(["case:done"]), false),
            (serde_json::json!("case:done"), false),
        ] {
            let kind = serde_json::json!({ "type": { "entity": {} }, "among": written });
            for read in [read(&kind), decode(&kind)] {
                assert!(
                    match &read {
                        Err(WireError::Uninhabited("among")) => empty,
                        Err(WireError::Malformed(_)) => !empty,
                        _ => false,
                    },
                    "{kind}: {read:?}"
                );
            }
        }
        let text = serde_json::json!({ "type": { "text": {} }, "among": { "case:done": {} } });
        assert_eq!(read(&text), Err(WireError::Uninhabited("among")));
        assert_eq!(decode(&text), Err(WireError::Uninhabited("among")));
    }

    /// A whole-domain prefix is written as a `domain`, not as a raw
    /// prefix — the trailing separator is an encoding detail, and a
    /// writer who forgets it silently loses the range narrowing.
    #[dialog_common::test]
    async fn it_writes_a_whole_domain_as_a_domain() {
        let kind = Type::from(ValueType::Symbol)
            .with_prefix("todo.list/")
            .expect("symbol is textual");
        let json = encode(&kind);

        assert_eq!(
            json.get("domain").and_then(|slot| slot.get("is")),
            Some(&Json::String("todo.list".into())),
            "the domain is written without its separator"
        );
        assert!(
            json.get("starts-with").is_none(),
            "a domain is not also written as a prefix"
        );
        assert_eq!(roundtrip(&kind), kind);
    }

    /// A prefix that does NOT end at the name boundary has no domain
    /// to name, so it stays a lexical prefix. Both forms round-trip.
    #[dialog_common::test]
    async fn it_keeps_a_partial_prefix_lexical() {
        let kind = Type::from(ValueType::Symbol)
            .with_prefix("todo.list/N")
            .expect("symbol is textual");
        let json = encode(&kind);

        assert_eq!(
            json.get("starts-with"),
            Some(&Json::String("todo.list/N".into())),
            "a prefix past the separator is not a domain"
        );
        assert!(json.get("domain").is_none());
        assert_eq!(roundtrip(&kind), kind);
    }

    /// The collection case: a domain plus a name shape. Both halves
    /// survive, and `name.case` says which half of a mixed domain the
    /// scan wants.
    #[dialog_common::test]
    async fn it_round_trips_a_keyed_collection() {
        for (shape, case) in [
            (NameShape::Position, "position"),
            (NameShape::Symbol, "symbol"),
        ] {
            let kind = Type::from(ValueType::Symbol)
                .with_prefix("xyz.tonk.notebook/")
                .expect("symbol is textual")
                .with_name_shape(shape)
                .expect("shapes compose with prefixes");
            let json = encode(&kind);

            assert_eq!(
                json.get("name").and_then(|slot| slot.get("case")),
                Some(&Json::String(case.into())),
            );
            assert_eq!(
                json.get("domain").and_then(|slot| slot.get("is")),
                Some(&Json::String("xyz.tonk.notebook".into())),
            );
            assert_eq!(roundtrip(&kind), kind);
        }
    }

    /// An optional refined type — the shape EVERY `maybe:` field with
    /// a constraint produces. The refinement belongs to the set, not
    /// to a member of it, so `option` rides alongside without
    /// disturbing it.
    #[dialog_common::test]
    async fn it_round_trips_an_optional_refined_type() {
        let kind = Type::from(ValueType::String)
            .optional()
            .with_prefix("alice")
            .expect("text is textual");

        let json = encode(&kind);
        let set = json.get("type").expect("a type set");
        assert!(set.get("text").is_some(), "the present type survives");
        assert!(set.get("option").is_some(), "so does admissible absence");
        assert_eq!(roundtrip(&kind), kind);
    }

    /// Conformance is an ARRAY because it is an intersection: every
    /// listed concept must hold. Two targets survive as two entries.
    #[dialog_common::test]
    async fn it_round_trips_conformance_as_an_intersection() {
        let kind = Type::from(ValueType::Entity)
            .with_conformance(ConceptRef("concept:abc".into()))
            .expect("entity conforms")
            .with_conformance(ConceptRef("concept:def".into()))
            .expect("entity conforms");

        let json = encode(&kind);
        let targets = json.get("as").and_then(Json::as_array).expect("an array");
        assert_eq!(targets.len(), 2, "both obligations are carried");
        assert_eq!(roundtrip(&kind), kind);
    }

    /// Order bounds are written as the literals they came from, not
    /// as the order-preserving bytes they are stored in.
    #[dialog_common::test]
    async fn it_round_trips_order_bounds() {
        let kind = Type::from(ValueType::UnsignedInt)
            .with_interval(&Value::UnsignedInt(5), true, true)
            .expect("uint is comparable")
            .with_interval(&Value::UnsignedInt(100), false, false)
            .expect("uint is comparable");

        let json = encode(&kind);
        assert_eq!(json.get(">="), Some(&Json::Number(5u64.into())));
        assert_eq!(json.get("<"), Some(&Json::Number(100u64.into())));
        assert_eq!(roundtrip(&kind), kind);
    }

    /// A decimal orders against every number, as any number does: a
    /// `decimal:` type bounded by a whole number, and a natural bounded by
    /// a decimal, are read back from a stored body as they were written.
    /// An infinite bound at its own end bounds nothing and keeps the
    /// decimals a `decimal:` type holds.
    #[dialog_common::test]
    fn it_reads_back_a_decimal_bound_against_any_number() {
        let decimal = Value::Decimal("0.5".parse().expect("a decimal"));
        for kind in [
            Type::from(ValueType::Decimal).with_interval(&Value::UnsignedInt(0), true, true),
            Type::from(ValueType::UnsignedInt).with_interval(&decimal, true, true),
        ] {
            let kind = kind.expect("a number bounds any number");
            let json = encode(&kind);
            assert_eq!(
                read(&json).unwrap_or_else(|error| panic!("{json}: {error}")),
                kind
            );
        }
        let unbounded = Type::from(ValueType::Decimal)
            .with_interval(&Value::Float(f64::INFINITY), true, false)
            .expect("every decimal is below infinity");
        assert!(unbounded.primitive_part().contains(ValueType::Decimal));
    }

    /// The cliff the `domain` slot exists to remove: a name shape
    /// narrows a scan to the shape's contiguous byte class ONLY when
    /// the prefix ends at the name boundary. One byte short and the
    /// shape falls back to a per-entry filter over the whole prefix
    /// range — same rows, a wider scan, and nothing to notice.
    ///
    /// Writing the domain without its separator makes the bad state
    /// unwritable: there is no way to spell a prefix that stops one
    /// byte early.
    #[dialog_common::test]
    async fn it_cannot_write_a_prefix_that_misses_the_name_boundary() {
        use crate::corpus::{Constrained, Selector};
        use dialog_corpus::tree::selector_range;
        use dialog_search_tree::Manifest;

        // What the format produces: a domain, separator included.
        let whole = decode(&serde_json::json!({
            "type": {"symbol": {}},
            "domain": {"is": "todo.list"},
            "name": {"case": "position"}
        }))
        .expect("a domain and a name shape");
        let refinement = whole.refinement().expect("refined");
        assert_eq!(
            refinement.prefix.as_deref(),
            Some("todo.list/"),
            "the separator is supplied on the way in, not by the writer"
        );

        // The degraded shape is still expressible through the raw
        // `starts-with` escape hatch — this pins the DIFFERENCE, so a
        // future change that routed domains through it would fail
        // here rather than quietly widen every collection scan.
        let partial = decode(&serde_json::json!({
            "type": {"symbol": {}},
            "starts-with": "todo.list/N",
            "name": {"case": "position"}
        }))
        .expect("a partial prefix is a valid lexical constraint");

        let range = |kind: &Type| {
            let selector: Selector<Constrained> = Selector::new()
                .the_starting_with(
                    kind.refinement()
                        .and_then(|r| r.prefix.clone())
                        .expect("a prefix"),
                )
                .with_name_shape(
                    kind.refinement()
                        .and_then(|r| r.name_shape)
                        .expect("a shape"),
                );
            selector_range(&selector, &Manifest::default())
        };

        assert_ne!(
            range(&whole),
            range(&partial),
            "a boundary prefix narrows to the shape's byte class; a partial \
             one cannot, and scans wider"
        );
    }

    /// Reading is looser than writing: the derived shape a rule was
    /// stored under before this module still loads.
    #[dialog_common::test]
    async fn it_reads_the_legacy_derived_form() {
        let kind = Type::from(ValueType::Symbol)
            .with_prefix("todo.list/")
            .expect("symbol is textual")
            .with_name_shape(NameShape::Position)
            .expect("shapes compose");
        let legacy = legacy(&kind);
        assert!(legacy.get("refined").is_some(), "{legacy}");

        assert_eq!(
            decode(&legacy),
            Ok(kind.clone()),
            "a stored type still loads"
        );
        assert_eq!(
            serde_json::from_value::<Type>(legacy).expect("reads"),
            kind,
            "and reads as the type it was"
        );
    }

    /// A constraint that cannot narrow anything is refused rather
    /// than silently yielding a variable that matches nothing.
    #[dialog_common::test]
    async fn it_rejects_constraints_that_admit_nothing() {
        let prefixed_boolean = serde_json::json!({
            "type": {"boolean": {}},
            "starts-with": "alice"
        });
        assert_eq!(
            decode(&prefixed_boolean),
            Err(WireError::Uninhabited("starts-with")),
            "a boolean has no lexical form to prefix"
        );

        let conforming_text = serde_json::json!({
            "type": {"text": {}},
            "as": [{"concept:abc": {}}]
        });
        assert_eq!(
            decode(&conforming_text),
            Err(WireError::Uninhabited("as")),
            "conformance is a property of entities"
        );
    }

    /// A misspelling is an error, not a silently dropped constraint.
    #[dialog_common::test]
    async fn it_rejects_names_it_does_not_know() {
        assert_eq!(
            decode(&serde_json::json!({"type": {"integer": {}}})),
            Err(WireError::UnknownVariant("integer".into())),
        );
        assert_eq!(
            decode(&serde_json::json!({"type": {"text": {}}, "named-by": "position"})),
            Err(WireError::UnknownSlot("named-by".into())),
        );
        assert_eq!(
            decode(&serde_json::json!({"type": {"symbol": {}}, "name": {"case": "sideways"}})),
            Err(WireError::Malformed("name: case")),
        );
    }

    /// The published shape, pinned. This is the contract a client
    /// writes against, so a change here is a change to the wire.
    #[dialog_common::test]
    async fn it_writes_the_documented_shape() {
        let kind = Type::from(ValueType::Symbol)
            .with_prefix("xyz.tonk.notebook/")
            .expect("symbol is textual")
            .with_name_shape(NameShape::Position)
            .expect("shapes compose");

        assert_eq!(
            encode(&kind),
            serde_json::json!({
                "type": {"symbol": {}},
                "domain": {"is": "xyz.tonk.notebook"},
                "name": {"case": "position"}
            })
        );
    }

    /// `kind` as a stored body holds it: its dag-cbor bytes.
    fn stored(kind: &Type) -> Vec<u8> {
        serde_ipld_dagcbor::to_vec(kind).expect("a type encodes")
    }

    /// The type stored `bytes` hold.
    fn restored(bytes: &[u8]) -> Type {
        serde_ipld_dagcbor::from_slice(bytes).expect("a stored type decodes")
    }

    /// Every number anywhere in `json`.
    fn numbers(json: &Json) -> Vec<Json> {
        match json {
            Json::Number(_) => vec![json.clone()],
            Json::Array(items) => items.iter().flat_map(numbers).collect(),
            Json::Object(entries) => entries.values().flat_map(numbers).collect(),
            _ => Vec::new(),
        }
    }

    /// EVERY set of types is stored as the names of its members and
    /// nothing else: the stored bytes are those of `{"type": {name: {},
    /// ...}}` built from the names alone, with no number in them. So the
    /// spelling, and the identity of a rule holding it, is a function of
    /// which types are in the set, whichever bit the lattice gives each:
    /// reordering or extending the bits changes no stored body and no
    /// identity.
    #[dialog_common::test]
    async fn it_stores_every_type_set_by_its_names_alone() {
        for bits in 0u16..(1 << VARIANTS.len()) {
            let mut primitive = Primitive::EMPTY;
            let mut names = Map::new();
            for (index, (name, value_type)) in VARIANTS.iter().enumerate() {
                if bits & (1 << index) == 0 {
                    continue;
                }
                names.insert((*name).into(), Json::Object(Map::new()));
                primitive = primitive.union(match value_type {
                    Some(value_type) => Primitive::from(*value_type),
                    None => Primitive::NOTHING,
                });
            }
            let kind = Type::from(primitive);
            let bytes = stored(&kind);
            let mut by_names = Map::new();
            by_names.insert("type".into(), Json::Object(names));
            assert_eq!(
                bytes,
                serde_ipld_dagcbor::to_vec(&Json::Object(by_names)).expect("encodes"),
                "set {bits:#014b} is stored as its names"
            );
            let json: Json = serde_ipld_dagcbor::from_slice(&bytes).expect("decodes");
            assert_eq!(numbers(&json), Vec::<Json>::new(), "{json}");
            assert_eq!(restored(&bytes), kind, "set {bits:#014b} reads back");
        }
    }

    /// Two lattice values that are one set of types are stored as the
    /// same bytes, however each was built.
    #[dialog_common::test]
    async fn it_stores_one_set_built_two_ways_as_the_same_bytes() {
        let pairs = [
            (
                Type::from(ValueType::Number),
                // `number:` is every number, decimals among them (#1050).
                Type::from(
                    Primitive::from(ValueType::Float)
                        .union(Primitive::from(ValueType::SignedInt))
                        .union(Primitive::from(ValueType::UnsignedInt))
                        .union(Primitive::from(ValueType::Decimal)),
                ),
            ),
            (
                Type::from(ValueType::Composite),
                Type::from(
                    Primitive::from(ValueType::List)
                        .union(Primitive::from(ValueType::Tuple))
                        .union(Primitive::from(ValueType::Map)),
                ),
            ),
            (
                Type::from(ValueType::CompositeRecord),
                Type::from(ValueType::Map),
            ),
            (
                Type::from(ValueType::Boolean).optional(),
                Type::from(Primitive::NOTHING.union(Primitive::from(ValueType::Boolean))),
            ),
        ];
        for (one, other) in pairs {
            assert_eq!(stored(&one), stored(&other), "{one} and {other}");
        }
        // The order a set's members are written in is not part of it.
        let forward: Type =
            serde_json::from_str(r#"{"type": {"int": {}, "text": {}, "uint": {}}}"#)
                .expect("reads");
        let backward: Type =
            serde_json::from_str(r#"{"type": {"uint": {}, "text": {}, "int": {}}}"#)
                .expect("reads");
        assert_eq!(stored(&forward), stored(&backward));
    }

    /// Every refinement a type can carry has a stored spelling that reads
    /// back as exactly the type it was, and writes the same bytes again:
    /// a prefix as a domain or as `starts-with`, a name shape, sized
    /// number types, conformance, and an interval over each comparable
    /// type, whose bound literal keeps its type, an integer the one
    /// integer type its value takes. A whole float bound on a type with an
    /// integer member is the integer it equals (see
    /// `it_writes_a_whole_float_bound_as_the_integer_it_equals`).
    #[dialog_common::test]
    async fn it_reads_every_refinement_back_as_it_was_stored() {
        let symbol = Value::Symbol("todo.list/name".parse().expect("a relation"));
        let entity = Value::Entity("did:key:z6Mkabc".parse().expect("an entity"));
        let mut kinds = vec![
            Type::from(ValueType::Symbol)
                .with_prefix("todo.list/")
                .expect("textual"),
            Type::from(ValueType::String)
                .with_prefix("ali")
                .expect("textual")
                .optional(),
            Type::from(ValueType::Symbol)
                .with_prefix("xyz.tonk.notebook/")
                .and_then(|kind| kind.with_name_shape(NameShape::Position))
                .expect("a keyed collection"),
            Type::from(ValueType::U8),
            Type::from(ValueType::U16)
                .intersect(&Type::from(ValueType::I8))
                .expect("views meet"),
            Type::from(ValueType::Entity)
                .with_conformance(ConceptRef("concept:abc".into()))
                .and_then(|kind| kind.with_conformance(ConceptRef("concept:def".into())))
                .expect("entities conform"),
        ];
        for (bound, kind) in [
            (Value::UnsignedInt(5), Type::from(Primitive::NUMERIC)),
            (Value::SignedInt(-3), Type::from(Primitive::NUMERIC)),
            (Value::Float(2.5), Type::from(Primitive::NUMERIC)),
            (Value::Float(5.0), Type::from(ValueType::Float)),
            (
                Value::String("did:key:z".into()),
                Type::from(ValueType::String),
            ),
            (symbol.clone(), Type::from(ValueType::Symbol)),
            (entity.clone(), Type::from(ValueType::Entity)),
            (Value::Bytes(vec![1, 2, 3]), Type::from(ValueType::Bytes)),
        ] {
            kinds.push(
                kind.with_interval(&bound, true, true)
                    .and_then(|kind| kind.with_interval(&bound, false, false))
                    .expect("comparable"),
            );
        }
        // Built directly, wider than a constructor leaves it: still read
        // back as built, not narrowed.
        kinds.push(Type::Refined(
            Primitive::ALL,
            Refinement {
                prefix: Some("a".into()),
                ..Refinement::default()
            },
        ));
        for kind in kinds {
            let bytes = stored(&kind);
            let json: Json = serde_ipld_dagcbor::from_slice(&bytes).expect("decodes");
            for legacy in ["primitive", "refined", "bits"] {
                assert!(json.get(legacy).is_none(), "{json}");
            }
            assert_eq!(restored(&bytes), kind, "{json} reads back as written");
            assert_eq!(
                stored(&restored(&bytes)),
                bytes,
                "{json} writes the same bytes"
            );
        }
    }

    /// A whole float bound on a type with an integer member is written,
    /// and so read back, as the integer it equals, which is the bound the
    /// rule's identity already reads it as: the type bounded `>= 5.0` and
    /// the one bounded `>= 5` are stored alike, and read back as the
    /// latter, whose bytes are their own spelling again.
    #[dialog_common::test]
    async fn it_writes_a_whole_float_bound_as_the_integer_it_equals() {
        let bounded = |bound: Value| {
            Type::from(Primitive::NUMERIC)
                .with_interval(&bound, true, true)
                .and_then(|kind| kind.with_interval(&bound, false, false))
                .expect("comparable")
        };
        let float = bounded(Value::Float(5.0));
        let whole = bounded(Value::UnsignedInt(5));
        assert_ne!(float, whole, "two types as built");
        assert_eq!(stored(&float), stored(&whole), "one spelling");
        assert_eq!(
            restored(&stored(&float)),
            whole,
            "read back as the whole bound"
        );
        assert_eq!(stored(&restored(&stored(&float))), stored(&whole));
    }

    /// An integer bound is written, and read, in the one integer type its
    /// value takes: a natural where no bound is negative, an integer where
    /// one is, so an integer of 3 and a natural of 3 are stored alike, and
    /// a natural beside a negative bound is an integer.
    #[dialog_common::test]
    async fn it_writes_an_integer_bound_in_one_integer_type() {
        let bounded = |lower: Value, upper: Value| {
            Type::from(Primitive::NUMERIC)
                .with_interval(&lower, true, true)
                .and_then(|kind| kind.with_interval(&upper, true, false))
                .expect("comparable")
        };
        let (natural, integer) = (Value::UnsignedInt(3), Value::SignedInt(3));
        assert_eq!(
            stored(&bounded(integer.clone(), integer)),
            stored(&bounded(natural.clone(), natural))
        );
        let spelled = serde_json::json!({
            "type": { "int": {} }, ">=": -3, "<=": { "natural:": 5 }
        });
        let read = read(&spelled).expect("one integer type holds both");
        assert_eq!(
            encode(&read),
            serde_json::json!({ "type": { "int": {} }, ">=": -3, "<=": { "integer:": 5 } })
        );
    }

    /// A bound whose bare JSON would read back as another type is written
    /// tagged by its type, as a rule body writes a constant; one that
    /// reads back as itself stays bare.
    #[dialog_common::test]
    async fn it_tags_a_bound_that_would_read_back_as_another_type() {
        let symbol = Value::Symbol("todo.list/name".parse().expect("a relation"));
        let kind = Type::from(ValueType::Symbol)
            .with_interval(&symbol, true, true)
            .expect("comparable");
        assert_eq!(
            encode(&kind).get(">="),
            Some(&serde_json::json!({"symbol:": "todo.list/name"}))
        );
        let natural = Type::from(Primitive::NUMERIC)
            .with_interval(&Value::UnsignedInt(5), true, true)
            .expect("comparable");
        assert_eq!(encode(&natural).get(">="), Some(&serde_json::json!(5)));
        assert_eq!(decode(&encode(&kind)), Ok(kind), "a /query reads it too");
    }

    /// Every legacy derived spelling, of a set and of each refinement,
    /// stored in dag-cbor as a release before named types stored it,
    /// still reads as the type it was.
    #[dialog_common::test]
    async fn it_reads_a_type_a_release_before_names_stored() {
        let kinds = [
            Type::from(ValueType::Boolean),
            Type::from(ValueType::String).optional(),
            Type::from(ValueType::U8),
            Type::from(ValueType::Symbol)
                .with_prefix("todo.list/")
                .and_then(|kind| kind.with_name_shape(NameShape::Symbol))
                .expect("refined"),
            Type::from(Primitive::NUMERIC)
                .with_interval(&Value::SignedInt(-3), false, true)
                .expect("comparable"),
            Type::from(ValueType::Entity)
                .with_conformance(ConceptRef("concept:abc".into()))
                .expect("entities conform"),
        ];
        for kind in kinds {
            let bytes = serde_ipld_dagcbor::to_vec(&legacy(&kind)).expect("encodes");
            assert_eq!(restored(&bytes), kind, "{}", legacy(&kind));
        }
        assert_eq!(
            legacy(&Type::from(ValueType::Boolean)),
            serde_json::json!({"primitive": {"bits": 2}}),
            "the shape a stored toggle rule held"
        );
    }

    /// A stored type is read only in a spelling the writer gives one: a
    /// domain of more than one name, a `starts-with` naming a domain, an
    /// `as` entry naming two concepts, a prefix, name shape or
    /// conformance on a type with no member that carries one, and a
    /// bound ordering no member of the type are each refused, as
    /// [`decode`] refuses the slots that leave no value. No release
    /// stored a type in one of these: the release before named types
    /// stored the bits, whose every interval, prefix and conformance in
    /// a corpus of its bodies sits on a member that carries it.
    #[dialog_common::test]
    async fn it_reads_no_spelling_the_writer_never_gives() {
        use serde_json::json;
        for (is, why) in [
            (
                json!({"type": {"text": {}}, "domain": {"is": "a/b"}}),
                "domain",
            ),
            (
                json!({"type": {"text": {}}, "domain": {"is": ""}}),
                "domain",
            ),
            (
                json!({"type": {"text": {}}, "starts-with": "todo.list/"}),
                "starts-with",
            ),
            (
                json!({"type": {"text": {}}, "starts-with": ""}),
                "starts-with",
            ),
            (
                json!({"type": {"entity": {}}, "as": [{"concept:b": {}, "concept:a": {}}]}),
                "as",
            ),
            (
                json!({"type": {"entity": {}}, "as": [{"concept:a": 1}]}),
                "as",
            ),
        ] {
            assert!(
                matches!(read(&is), Err(WireError::Malformed(what)) if what.starts_with(why)),
                "{is}: {:?}",
                read(&is)
            );
        }
        for (is, slot) in [
            (
                json!({"type": {"boolean": {}}, "starts-with": "ab"}),
                "starts-with",
            ),
            (
                json!({"type": {"uint": {}}, "domain": {"is": "todo.list"}}),
                "domain",
            ),
            (
                json!({"type": {"text": {}}, "name": {"case": "symbol"}}),
                "name",
            ),
            (
                json!({"type": {"text": {}}, "as": [{"concept:a": {}}]}),
                "as",
            ),
        ] {
            assert!(
                matches!(read(&is), Err(WireError::Uninhabited(what)) if what == slot),
                "{is}: {:?}",
                read(&is)
            );
        }
        for (is, slot) in [
            (
                json!({"type": {"text": {}}, ">=": {"symbol:": "a/b"}}),
                ">=",
            ),
            (json!({"type": {"text": {}}, "<": 5}), "<"),
            (json!({"type": {"uint": {}}, ">=": "a"}), ">="),
            (json!({"type": {"boolean": {}}, ">=": true}), ">="),
            (json!({"type": {"option": {}}, "<=": 5}), "<="),
        ] {
            assert!(
                matches!(read(&is), Err(WireError::Bound { slot: at, .. }) if at == slot),
                "{is}: {:?}",
                read(&is)
            );
        }
        for is in [
            json!({"type": {"text": {}}, "domain": {"is": "todo.list"}}),
            json!({"type": {"text": {}}, "starts-with": "todo.list/N"}),
            json!({"type": {"entity": {}}, "as": [{"concept:a": {}}, {"concept:b": {}}]}),
            json!({"type": {"symbol": {}, "option": {}}, ">=": {"symbol:": "a/b"}}),
            json!({"type": {"uint": {}, "text": {}}, "<=": 5}),
        ] {
            let kind = read(&is).unwrap_or_else(|error| panic!("{is}: {error}"));
            assert_eq!(encode(&kind), is, "{is}: written as read");
        }
        assert!(
            read(&json!({">=": "a"})).is_ok(),
            "a type naming no set admits a text a text bound orders"
        );
    }
}
