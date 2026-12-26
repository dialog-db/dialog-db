//! Value types for semantic triple objects.
//!
//! This module defines the [`Value`] enum which represents all possible value
//! types that can be stored as the object part of semantic triples, along with
//! type information and serialization utilities.

use std::{
    cmp::Ordering,
    fmt::{Debug, Display, Formatter, Result as FmtResult},
    hash::{Hash, Hasher},
    marker::PhantomData,
    str::FromStr,
};

use super::composite::{Body, Read};
use crate::Blake3Hash;
use crate::Cardinality;
use crate::{Composite, DialogCorpusError, Entity, Relation, TypeError, make_reference};
use base58::{FromBase58, ToBase58};
use dialog_number::{Number, Rounding};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de};
use std::borrow::Cow;
use std::ops::Deref;

/// A finite number. A read through a scaled attribute remembers the
/// view for cardinality-one write-back. Only the number enters identity.
#[derive(Clone, Debug)]
pub struct Decimal {
    number: Box<Number>,
    places: Option<u32>,
}

impl Deref for Decimal {
    type Target = Number;
    fn deref(&self) -> &Number {
        &self.number
    }
}

impl PartialEq for Decimal {
    fn eq(&self, other: &Self) -> bool {
        self.number == other.number
    }
}
impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.number.partial_cmp(&other.number)
    }
}
impl Display for Decimal {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        Display::fmt(&self.number, f)
    }
}

impl FromStr for Decimal {
    type Err = dialog_number::DecimalError;
    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Ok(Self {
            number: Box::new(text.parse()?),
            places: None,
        })
    }
}

impl Value {
    /// Construct an exact decimal, rejecting infinities and NaN.
    pub fn decimal(number: Number) -> Result<Self, dialog_number::DecimalError> {
        number
            .decimal_scale()
            .ok_or(dialog_number::DecimalError::NonFinite)?;
        Ok(Self::Decimal(Decimal {
            number: Box::new(number),
            places: None,
        }))
    }
}

/// All value type representations a [`Fact`](crate::Fact) may carry
///
/// # Serialization
///
/// A binary format (one whose serializer is not human readable, such as
/// dag-cbor) writes a value as a one-entry map from the entity that
/// names its type to its payload: `{"text:": "foo:"}`,
/// `{"entity:": "foo:"}`, `{"natural:": 5}`. Those are the bytes a rule
/// or an attribute hashes into its identity, so two values of different
/// types never share an identity, and a value decodes as the type it was
/// written as.
///
/// A human-readable format (JSON) writes the bare payload, `"foo:"` or
/// `5`, wherever it reads back as the same value, and the tagged form
/// where it would not: text that parses as a URI, a symbol, a
/// non-negative signed integer and a record. It reads a bare payload as
/// the first type it fits: a string that parses as a URI is an entity,
/// other text is text, and an integer is natural unless it is negative.
/// Every format reads the tagged form, and the bare payloads earlier
/// releases wrote in binary.
#[derive(Debug, Clone, PartialOrd)]
pub enum Value {
    /// A byte buffer
    Bytes(Vec<u8>),
    /// An [`Entity`]
    Entity(Entity),
    /// A boolean
    Boolean(bool),
    /// A UTF-8 string
    String(String),
    /// A 128-bit unsigned integer
    // TODO: Use a different encoding?
    UnsignedInt(u128),
    /// A 128-bit signed integer
    SignedInt(i128),
    /// A floating point number
    Float(f64),
    /// An exact decimal, encoded in the shared number band.
    Decimal(Decimal),
    /// TBD structured data (flatbuffers?)
    Record(Vec<u8>),
    /// A symbol type, used to distinguish attributes from other strings
    Symbol(Relation),
    /// A map or a list of values (see [`Composite`]).
    Composite(Composite),
}

/// A value as its bare payload, untagged: how a human-readable format
/// writes a value, and how every format wrote one before values were
/// tagged. Variants that share a payload shape share an encoding, so
/// reading picks the first variant the payload fits.
#[derive(Serialize)]
#[serde(untagged)]
enum Bare<'a> {
    Bytes(&'a Vec<u8>),
    Entity(&'a Entity),
    Boolean(bool),
    String(&'a String),
    UnsignedInt(u128),
    SignedInt(i128),
    Float(f64),
    Decimal(String),
    Record(&'a Vec<u8>),
    Symbol(&'a Relation),
    Composite(&'a Composite),
}

impl Value {
    fn bare(&self) -> Bare<'_> {
        match self {
            Value::Bytes(bytes) => Bare::Bytes(bytes),
            Value::Entity(entity) => Bare::Entity(entity),
            Value::Boolean(boolean) => Bare::Boolean(*boolean),
            Value::String(string) => Bare::String(string),
            Value::UnsignedInt(natural) => Bare::UnsignedInt(*natural),
            Value::SignedInt(integer) => Bare::SignedInt(*integer),
            Value::Float(float) => Bare::Float(*float),
            Value::Decimal(n) => Bare::Decimal(n.to_string()),
            Value::Record(record) => Bare::Record(record),
            Value::Symbol(relation) => Bare::Symbol(relation),
            Value::Composite(composite) => Bare::Composite(composite),
        }
    }
}

impl Value {
    /// This number read through the number type `kind`, or `None` when the
    /// view does not see it. Number types are views over one domain of
    /// numbers: a float view reads every number as a float, an integer view
    /// reads every number with a fraction as its floor, and a natural view
    /// reads the numbers that are not negative the same way. A view coerces
    /// only where it loses precision and filters what is out of its range
    /// (`notes/identity-storage-notation.md`, Views read and write). A value
    /// that is not a number, or a `kind` that is not a number type, is
    /// returned as it is.
    pub fn viewed_as(self, kind: ValueDataType) -> Option<Value> {
        fn floor(float: f64) -> Option<f64> {
            float.is_finite().then(|| float.floor())
        }
        if kind.is_view() {
            return self.viewed_through(kind);
        }
        if self.data_type().is_number() && kind == ValueDataType::Decimal {
            let n = self.number()?;
            n.decimal_scale()?;
            // No commit writes a number past the place limit, so one here
            // is a peer's. Every decimal and integer read omits it (the
            // integer arms and `decimal:N` through `decimal_round`, which
            // refuses it), so no peer reads it as a different number.
            // TODO(#1159): report such a row as set aside once replicas
            // report data set aside, instead of omitting it silently.
            if n.exceeds_decimal_places() {
                return None;
            }
            return Value::decimal(n).ok();
        }
        Some(match (self, kind) {
            (Value::Decimal(n), ValueDataType::Float) => Value::Float(n.to_f64()),
            (Value::Decimal(n), ValueDataType::SignedInt) => {
                Value::SignedInt(n.decimal_round(0, Rounding::Floor).ok()?.to_i128()?)
            }
            (Value::Decimal(n), ValueDataType::UnsignedInt) => {
                Value::UnsignedInt(n.decimal_round(0, Rounding::Floor).ok()?.to_u128()?)
            }
            (Value::UnsignedInt(natural), ValueDataType::SignedInt) => {
                Value::SignedInt(i128::try_from(natural).ok()?)
            }
            (Value::UnsignedInt(natural), ValueDataType::Float) => Value::Float(natural as f64),
            (Value::SignedInt(integer), ValueDataType::UnsignedInt) => {
                Value::UnsignedInt(u128::try_from(integer).ok()?)
            }
            (Value::SignedInt(integer), ValueDataType::Float) => Value::Float(integer as f64),
            // A float is the decimal it prints as, so its floor is read
            // through that decimal, as the band reads it: `1e30` is the
            // natural `10^30`, not the float's binary value.
            (Value::Float(float), ValueDataType::SignedInt) => {
                Value::SignedInt(Number::from(floor(float)?).to_i128()?)
            }
            (Value::Float(float), ValueDataType::UnsignedInt) => {
                Value::UnsignedInt(Number::from(floor(float)?).to_u128()?)
            }
            (value, _) => value,
        })
    }

    /// This number read through the sized number type `view`: read through
    /// its storage type, then filtered to its range (`natural:8` does not see
    /// 256) or, for `float:32`, rounded to the nearest single-precision float
    /// and filtered where a finite number is past its range.
    fn viewed_through(self, view: ValueDataType) -> Option<Value> {
        if !self.data_type().is_number() {
            return Some(self);
        }
        let viewed = self.viewed_as(view.storage())?;
        let fits = match (&viewed, view) {
            (Value::UnsignedInt(natural), _) => {
                let bits = match view {
                    ValueDataType::U8 => 8,
                    ValueDataType::U16 => 16,
                    ValueDataType::U32 => 32,
                    ValueDataType::U64 => 64,
                    _ => 128,
                };
                bits == 128 || *natural < 1u128 << bits
            }
            (Value::SignedInt(integer), _) => {
                let bits = match view {
                    ValueDataType::I8 => 8,
                    ValueDataType::I16 => 16,
                    ValueDataType::I32 => 32,
                    ValueDataType::I64 => 64,
                    _ => 128,
                };
                bits == 128 || (-(1i128 << (bits - 1))..1i128 << (bits - 1)).contains(integer)
            }
            (Value::Float(float), ValueDataType::F32) => {
                !float.is_finite() || float.abs() <= f64::from(f32::MAX)
            }
            _ => true,
        };
        if !fits {
            return None;
        }
        Some(match (viewed, view) {
            (Value::Decimal(n), ValueDataType::DecimalPlaces(scale)) => Value::Decimal(Decimal {
                number: Box::new(n.decimal_round(scale, Rounding::Floor).ok()?),
                places: Some(scale),
            }),
            // NaN is one value: narrowing it may keep or drop its payload
            // depending on the target, so it reads as the canonical NaN on
            // every target.
            (Value::Float(float), ValueDataType::F32) if float.is_nan() => Value::Float(f64::NAN),
            (Value::Float(float), ValueDataType::F32) => Value::Float(f64::from(float as f32)),
            (viewed, _) => viewed,
        })
    }

    /// The view through which a constant or write observes stored numbers.
    pub fn lens(&self) -> ValueDataType {
        match self {
            Self::Decimal(Decimal {
                places: Some(n), ..
            }) => ValueDataType::DecimalPlaces(*n),
            _ => self.data_type(),
        }
    }

    /// Whether this stored value is `asserted` as a reader of it observes
    /// it: a number is the number it is, whatever type holds either (the
    /// integer 4 is a stored 4.0 and not a stored 4.3, #1145), but read
    /// through the places of a decimal written with them (a `decimal:2`
    /// `4.36` observes a stored `4.369` as `4.36`, R69); any other value
    /// as it is. A query constant matches the rows that are its number,
    /// and a cardinality-one assertion of the number its cell holds is a
    /// no-op.
    pub fn reads_as(&self, asserted: &Value) -> bool {
        if self.data_type().is_number() && asserted.data_type().is_number() {
            return match asserted.lens() {
                lens @ ValueDataType::DecimalPlaces(_) => self
                    .clone()
                    .viewed_as(lens)
                    .is_some_and(|viewed| viewed.same_number(asserted)),
                _ => self.same_number(asserted),
            };
        }
        self == asserted
    }

    /// Whether this stored value and `asserted` are one to a reader through
    /// the number type `lens`: the type reads both, as one number, as
    /// `integer:` reads a stored `4.3` and an asserted `4`. Without a type,
    /// as [`reads_as`](Self::reads_as) says.
    pub fn reads_through(&self, asserted: &Value, lens: Option<ValueDataType>) -> bool {
        let Some(lens) = lens else {
            return self.reads_as(asserted);
        };
        match (
            self.clone().viewed_as(lens),
            asserted.clone().viewed_as(lens),
        ) {
            (Some(stored), Some(asserted)) => stored.same_number(&asserted),
            _ => false,
        }
    }

    /// Whether this is a narrower representation than `other` of a
    /// number both may be: the natural over the integer over the float,
    /// and of two floats (the zeros) the positive one. The narrowest is
    /// what a read of the band yields, so of one number held as two types
    /// it is the one an election, a key or a binding keeps.
    pub fn narrower(&self, other: &Value) -> bool {
        fn width(value: &Value) -> u8 {
            match value {
                Value::UnsignedInt(_) => 0,
                Value::SignedInt(_) => 1,
                Value::Decimal(_) => 3,
                _ => 2,
            }
        }
        match (self, other) {
            (Value::Float(a), Value::Float(b)) => a.is_sign_positive() && b.is_sign_negative(),
            _ => width(self) < width(other),
        }
    }

    /// Whether this and `other` are one number, by the identity the band
    /// gives numbers: the natural 3, the integer 3 and the float 3.0 are
    /// one, `-0.0` is 0, and a float is the decimal it prints as, so
    /// `1e30` is the natural `10^30` while `2^64` as a float is the natural
    /// 18446744073709552000 and not `2^64`. Two values that are not both
    /// numbers are the same number when they are equal.
    ///
    /// This is the one equality of numbers every comparison of values
    /// decides by: an equality, a pattern's value, a pinned scan, a
    /// formula's output against its constant and a join of a variable,
    /// so each agrees with every other of a value, the zeros included.
    /// Two numbers of one type compare without allocating: two whole
    /// numbers by their value, two floats as IEEE-754 compares them
    /// (`-0.0` is `0.0`), but for NaN, which is one value, equal to
    /// itself.
    pub fn same_number(&self, other: &Value) -> bool {
        match (self, other) {
            (Value::UnsignedInt(a), Value::UnsignedInt(b)) => a == b,
            (Value::SignedInt(a), Value::SignedInt(b)) => a == b,
            (Value::Float(a), Value::Float(b)) => a == b || (a.is_nan() && b.is_nan()),
            _ if !self.data_type().is_number() || !other.data_type().is_number() => self == other,
            _ => match (self.number(), other.number()) {
                (Some(a), Some(b)) => a == b,
                _ => self == other,
            },
        }
    }

    /// How this number orders against `other` by value, as the band keys
    /// them: the natural 3, the integer 3 and the float 3.0 are equal, a
    /// negative integer is less than every natural, `-0.0` is 0, NaN is
    /// less than every other number and equal to itself, so the order is
    /// total. `None` unless both are numbers. Two whole numbers, and a
    /// whole number and a float while the whole number is at most `2^53`
    /// in size, compare without allocating; beyond that they compare
    /// through the band's [`Number`], which reads a float as the decimal
    /// it prints as.
    pub fn cmp_number(&self, other: &Value) -> Option<Ordering> {
        /// The largest size a whole number has that every float near it
        /// tells apart from its neighbours.
        const EXACT: u128 = 1 << 53;
        let whole_against_float = |whole: &Value, size: u128, negative: bool, float: f64| {
            if float.is_nan() {
                return Some(Ordering::Greater);
            }
            if size <= EXACT {
                let whole = if negative {
                    -(size as f64)
                } else {
                    size as f64
                };
                return whole.partial_cmp(&float);
            }
            Some(whole.number()?.cmp(&Number::from(float)))
        };
        match (self, other) {
            (Value::UnsignedInt(a), Value::UnsignedInt(b)) => Some(a.cmp(b)),
            (Value::SignedInt(a), Value::SignedInt(b)) => Some(a.cmp(b)),
            (Value::UnsignedInt(a), Value::SignedInt(b)) => Some(match u128::try_from(*b) {
                Ok(b) => a.cmp(&b),
                Err(_) => Ordering::Greater,
            }),
            (Value::SignedInt(_), Value::UnsignedInt(_)) => {
                other.cmp_number(self).map(Ordering::reverse)
            }
            (Value::Float(a), Value::Float(b)) => Some(match (a.is_nan(), b.is_nan()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Less,
                (false, true) => Ordering::Greater,
                (false, false) => a.partial_cmp(b)?,
            }),
            (Value::UnsignedInt(a), Value::Float(b)) => whole_against_float(self, *a, false, *b),
            (Value::SignedInt(a), Value::Float(b)) => {
                whole_against_float(self, a.unsigned_abs(), *a < 0, *b)
            }
            (Value::Float(_), Value::UnsignedInt(_) | Value::SignedInt(_)) => {
                other.cmp_number(self).map(Ordering::reverse)
            }
            // Last and out of line: a decimal is rare, and keeping its
            // order out of this match keeps the common numbers' order small.
            (Value::Decimal(_), _) | (_, Value::Decimal(_)) => decimal_order(self, other),
            _ => None,
        }
    }

    /// The number this value is, when it is one: the identity the band keys
    /// it by.
    pub fn number(&self) -> Option<Number> {
        Some(match self {
            Value::UnsignedInt(natural) => Number::from(*natural),
            Value::SignedInt(integer) => Number::from(*integer),
            Value::Float(float) => Number::from(*float),
            Value::Decimal(n) => (**n).clone(),
            _ => return None,
        })
    }

    /// This value as `kind`, where `kind` reads the same spelling or
    /// number: text as an entity or a symbol when it parses as one, an
    /// entity as text or a symbol, a natural number as a signed integer
    /// and back when it fits, bytes as a record and back. Any other value
    /// is returned as it is.
    ///
    /// A bare constant decodes as the first type its payload fits, so a
    /// constant written bare (by JSON, or by a release before constants
    /// were tagged) may name the right value under the wrong type; a slot
    /// that declares its type conforms it.
    pub fn conform(self, kind: ValueDataType) -> Value {
        // A decimal the view holds, read through it. One it does not hold,
        // such as a peer's past the place limit, is left as it is.
        if matches!(
            kind,
            ValueDataType::Decimal | ValueDataType::DecimalPlaces(_)
        ) && let Some(viewed) = self
            .clone()
            .viewed_as(kind)
            .filter(|viewed| self.data_type().is_number() && viewed.same_number(&self))
        {
            return viewed;
        }
        match (self, kind.storage()) {
            (Value::Entity(entity), ValueDataType::String) => Value::String(entity.to_string()),
            (Value::String(text), ValueDataType::Entity) => match Entity::from_str(&text) {
                Ok(entity) => Value::Entity(entity),
                Err(_) => Value::String(text),
            },
            (Value::String(text), ValueDataType::Symbol) => match Relation::from_str(&text) {
                Ok(relation) => Value::Symbol(relation),
                Err(_) => Value::String(text),
            },
            (Value::Entity(entity), ValueDataType::Symbol) => {
                match Relation::from_str(&entity.to_string()) {
                    Ok(relation) => Value::Symbol(relation),
                    Err(_) => Value::Entity(entity),
                }
            }
            (Value::Symbol(relation), ValueDataType::String) => Value::String(relation.to_string()),
            (Value::UnsignedInt(natural), ValueDataType::SignedInt) => {
                match i128::try_from(natural) {
                    Ok(integer) => Value::SignedInt(integer),
                    Err(_) => Value::UnsignedInt(natural),
                }
            }
            (Value::SignedInt(integer), ValueDataType::UnsignedInt) => {
                match u128::try_from(integer) {
                    Ok(natural) => Value::UnsignedInt(natural),
                    Err(_) => Value::SignedInt(integer),
                }
            }
            (Value::Bytes(bytes), ValueDataType::Record) => Value::Record(bytes),
            (Value::Record(record), ValueDataType::Bytes) => Value::Bytes(record),
            (value, _) => value,
        }
    }

    /// This value as its bare payload in every format, untagged. Two
    /// values of different types can share it (the text `foo:` and the
    /// entity `foo:`), so it suits only an encoding that has to keep the
    /// spelling earlier releases wrote, such as an identity minted from
    /// values before they were tagged.
    pub fn untagged(&self) -> impl Serialize + '_ {
        self.bare()
    }

    /// Whether this value's bare payload reads back as this value: the
    /// first type the payload fits is its own. Text that parses as a URI
    /// reads back as an entity, a symbol as text, a non-negative signed
    /// integer as a natural number and a record as bytes.
    fn reads_back_bare(&self) -> bool {
        match self {
            Value::String(text) => Entity::from_str(text).is_err(),
            Value::SignedInt(integer) => *integer < 0,
            Value::Decimal(_) | Value::Symbol(_) | Value::Record(_) | Value::Composite(_) => false,
            Value::Bytes(_)
            | Value::Entity(_)
            | Value::Boolean(_)
            | Value::UnsignedInt(_)
            | Value::Float(_) => true,
        }
    }
}

impl Serialize for Value {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() && self.reads_back_bare() {
            return self.bare().serialize(serializer);
        }
        use serde::ser::SerializeMap;
        let mut map = serializer.serialize_map(Some(1))?;
        map.serialize_entry(&self.data_type().uri(), &self.bare())?;
        map.end()
    }
}

impl<'de> Deserialize<'de> for Value {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Read::deserialize(deserializer)?
            .value()
            .map_err(de::Error::custom)
    }
}

impl<'de> Deserialize<'de> for Read {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(ValueVisitor)
    }
}

/// An integer payload, read through `deserialize_any`. Reading a `u128`
/// or an `i128` directly asks for `deserialize_u128` or
/// `deserialize_i128`, which the buffer serde reads an untagged or
/// flattened map into does not implement, so a tagged integer inside
/// one would fail to decode.
struct Integral(i128);

impl<'de> Deserialize<'de> for Integral {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl de::Visitor<'_> for Visitor {
            type Value = Integral;
            fn expecting(&self, formatter: &mut Formatter<'_>) -> FmtResult {
                formatter.write_str("an integer")
            }
            fn visit_u64<E: de::Error>(self, natural: u64) -> Result<Integral, E> {
                Ok(Integral(natural.into()))
            }
            fn visit_i64<E: de::Error>(self, integer: i64) -> Result<Integral, E> {
                Ok(Integral(integer.into()))
            }
            fn visit_u128<E: de::Error>(self, natural: u128) -> Result<Integral, E> {
                i128::try_from(natural)
                    .map(Integral)
                    .map_err(|_| E::custom(format!("{natural} is out of range")))
            }
            fn visit_i128<E: de::Error>(self, integer: i128) -> Result<Integral, E> {
                Ok(Integral(integer))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

/// Reads a value in its tagged form, or as a bare payload, which it
/// reads as the first of [`Bare`]'s variants the payload fits: a
/// sequence of bytes is bytes, a string that parses as a URI is an
/// entity and any other string is text, and an integer is natural
/// unless it is negative.
struct ValueVisitor;

const TWO_TYPES: &str = "a tagged value names one type";

impl<'de> de::Visitor<'de> for ValueVisitor {
    type Value = Read;

    fn expecting(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str("a value, tagged by its type entity or bare")
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Read, A::Error> {
        let Some(name) = map.next_key::<String>()? else {
            return Err(de::Error::custom("an empty map names no type"));
        };
        let kind = ValueDataType::ALL
            .into_iter()
            .find(|kind| kind.uri() == name)
            .ok_or_else(|| de::Error::custom(format!("`{name}` names no type")))?;
        let value =
            match kind {
                ValueDataType::Bytes => Value::Bytes(map.next_value()?),
                ValueDataType::Entity => Value::Entity(map.next_value()?),
                ValueDataType::Boolean => Value::Boolean(map.next_value()?),
                ValueDataType::String => Value::String(map.next_value()?),
                ValueDataType::UnsignedInt => {
                    let Integral(integer) = map.next_value()?;
                    Value::UnsignedInt(u128::try_from(integer).map_err(|_| {
                        de::Error::custom(format!("{integer} is not a natural number"))
                    })?)
                }
                ValueDataType::SignedInt => {
                    let Integral(integer) = map.next_value()?;
                    Value::SignedInt(integer)
                }
                ValueDataType::Decimal => Value::Decimal(
                    map.next_value::<String>()?
                        .parse()
                        .map_err(de::Error::custom)?,
                ),
                ValueDataType::Float => {
                    let float: f64 = map.next_value()?;
                    if float.is_nan() {
                        return Err(de::Error::custom("NaN is not a value"));
                    }
                    Value::Float(float)
                }
                ValueDataType::Record => Value::Record(map.next_value()?),
                ValueDataType::Symbol => Value::Symbol(map.next_value()?),
                ValueDataType::Composite
                | ValueDataType::Map
                | ValueDataType::CompositeRecord
                | ValueDataType::Tuple
                | ValueDataType::List => {
                    let Body(read) = map.next_value()?;
                    if !read.holds(kind) {
                        let value = read.value().map_err(de::Error::custom)?;
                        return Err(de::Error::custom(format!(
                            "{value:?} is not a {}",
                            kind.uri()
                        )));
                    }
                    if map.next_key::<de::IgnoredAny>()?.is_some() {
                        return Err(de::Error::custom(TWO_TYPES));
                    }
                    return Ok(read);
                }
                // Any number (`number:`) or one a sized number type holds
                // (`natural:8` .. `float:64`), read as its bare spelling reads and
                // held in the view's storage type.
                number => {
                    let value: Value = map.next_value()?;
                    if !number.holds(&value) {
                        return Err(de::Error::custom(format!(
                            "{value:?} is not a {}",
                            number.uri()
                        )));
                    }
                    value.clone().viewed_as(number).unwrap_or(value)
                }
            };
        if map.next_key::<de::IgnoredAny>()?.is_some() {
            return Err(de::Error::custom(TWO_TYPES));
        }
        Ok(Read::Value(value))
    }

    fn visit_str<E: de::Error>(self, text: &str) -> Result<Read, E> {
        self.visit_string(text.to_owned())
    }

    fn visit_string<E: de::Error>(self, text: String) -> Result<Read, E> {
        Ok(Read::Value(match Entity::from_str(&text) {
            Ok(entity) => Value::Entity(entity),
            Err(_) => Value::String(text),
        }))
    }

    fn visit_bool<E: de::Error>(self, boolean: bool) -> Result<Read, E> {
        Ok(Read::Value(Value::Boolean(boolean)))
    }

    fn visit_u64<E: de::Error>(self, natural: u64) -> Result<Read, E> {
        Ok(Read::Value(Value::UnsignedInt(natural.into())))
    }

    fn visit_u128<E: de::Error>(self, natural: u128) -> Result<Read, E> {
        Ok(Read::Value(Value::UnsignedInt(natural)))
    }

    fn visit_i64<E: de::Error>(self, integer: i64) -> Result<Read, E> {
        self.visit_i128(integer.into())
    }

    fn visit_i128<E: de::Error>(self, integer: i128) -> Result<Read, E> {
        Ok(Read::Value(match u128::try_from(integer) {
            Ok(natural) => Value::UnsignedInt(natural),
            Err(_) => Value::SignedInt(integer),
        }))
    }

    fn visit_f64<E: de::Error>(self, float: f64) -> Result<Read, E> {
        if float.is_nan() {
            return Err(E::custom("NaN is not a value"));
        }
        Ok(Read::Value(Value::Float(float)))
    }

    fn visit_bytes<E: de::Error>(self, bytes: &[u8]) -> Result<Read, E> {
        Ok(Read::Value(Value::Bytes(bytes.to_vec())))
    }

    fn visit_byte_buf<E: de::Error>(self, bytes: Vec<u8>) -> Result<Read, E> {
        Ok(Read::Value(Value::Bytes(bytes)))
    }

    fn visit_seq<A: de::SeqAccess<'de>>(self, mut seq: A) -> Result<Read, A::Error> {
        let mut bytes = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(byte) = seq.next_element::<u8>()? {
            bytes.push(byte);
        }
        Ok(Read::Value(Value::Bytes(bytes)))
    }
}

impl Value {
    /// Get the [`ValueDataType`] that corresponds to this variant of [`Value`]
    #[inline]
    pub fn data_type(&self) -> ValueDataType {
        match self {
            Value::Bytes(_) => ValueDataType::Bytes,
            Value::Entity(_) => ValueDataType::Entity,
            Value::Boolean(_) => ValueDataType::Boolean,
            Value::String(_) => ValueDataType::String,
            Value::UnsignedInt(_) => ValueDataType::UnsignedInt,
            Value::SignedInt(_) => ValueDataType::SignedInt,
            Value::Float(_) => ValueDataType::Float,
            Value::Decimal(_) => ValueDataType::Decimal,
            Value::Record(_) => ValueDataType::Record,
            Value::Symbol(_) => ValueDataType::Symbol,
            Value::Composite(composite) => composite.kind().data_type(),
        }
    }

    /// Bytes two values share exactly when they are one value: for a
    /// number, the band's encoding of the number it is, whatever type
    /// holds it, so the natural 3, the integer 3 and the float 3.0 are
    /// one key, as they are one key in the index and one identity; for
    /// any other value, its type's byte and its bytes. Cheaper than a
    /// reference, for keying rows in memory.
    pub fn identity_key(&self) -> Vec<u8> {
        let mut key = Vec::with_capacity(17);
        key.push(self.data_type().band(NUMBER_BAND).byte());
        // Append borrowed payloads directly, without an intermediate Vec.
        match self {
            Value::UnsignedInt(natural) => dialog_number::encode_u128(*natural, &mut key),
            Value::SignedInt(integer) => dialog_number::encode_i128(*integer, &mut key),
            Value::Float(float) => dialog_number::encode_f64(*float, &mut key),
            Value::Decimal(number) => key.extend_from_slice(&number.to_bytes()),
            Value::Entity(entity) => key.extend_from_slice(entity.as_str().as_bytes()),
            Value::String(text) => key.extend_from_slice(text.as_bytes()),
            Value::Bytes(bytes) | Value::Record(bytes) => key.extend_from_slice(bytes),
            Value::Symbol(attribute) => key.extend_from_slice(attribute.key_bytes()),
            Value::Boolean(value) => key.push(u8::from(*value)),
            Value::Composite(value) => key.extend_from_slice(&value.to_bytes()),
        }
        key
    }

    /// Convert this [`Value`] to its byte representation
    pub fn to_bytes(&self) -> Vec<u8> {
        match self {
            Value::Bytes(bytes) => bytes.to_owned(),
            Value::Entity(entity) => entity.as_str().as_bytes().to_owned(),
            Value::Boolean(value) => vec![u8::from(*value)],
            Value::String(string) => string.as_bytes().to_vec(),
            Value::UnsignedInt(value) => value.to_le_bytes().to_vec(),
            Value::SignedInt(value) => value.to_le_bytes().to_vec(),
            Value::Float(value) => value.to_le_bytes().to_vec(),
            Value::Decimal(n) => n.to_bytes(),
            Value::Record(value) => value.to_owned(),
            // TODO: Change this to bytes of string representation
            Value::Symbol(value) => value.key_bytes().to_vec(),
            Value::Composite(composite) => composite.to_bytes().into_owned(),
        }
    }

    /// Serialize this [`Value`] to a UTF-8 string
    pub fn to_utf8(&self) -> String {
        match self {
            Value::Bytes(bytes) => format!("bytes:{}", bytes.to_base58()),
            Value::Entity(raw) => format!("entity:{}", raw),
            Value::Boolean(value) => format!("boolean:{}", value),
            Value::String(string) => format!("string:{}", string),
            Value::UnsignedInt(number) => format!("uint:{}", number),
            Value::SignedInt(number) => format!("sint:{}", number),
            Value::Float(number) => format!("float:{}", number),
            Value::Decimal(n) => format!("decimal:{n}"),
            Value::Record(record) => format!("record:{}", record.to_base58()),
            Value::Symbol(attribute) => format!("attribute:{}", attribute),
            Value::Composite(composite) => {
                format!("composite:{}", composite.to_bytes().to_base58())
            }
        }
    }

    /// Produce a hash reference to this [`Value`]
    pub fn to_reference(&self) -> Blake3Hash {
        make_reference(self.to_bytes())
    }

    /// The stratum this value belongs to: the relation, among those one
    /// attribute names, that a claim of it is a claim of. A cardinality-one
    /// write succeeds only the claims of its own stratum. Numbers of every
    /// type are one stratum, as the band keys them; every other type is a
    /// stratum of its own, so a listed text, a prefixed text and a text are
    /// one (they are all text).
    pub fn stratum(&self) -> ValueDataType {
        self.data_type().band(NUMBER_BAND)
    }

    /// What an election compares two values by when nothing else
    /// separates them: the hash of this value's
    /// [`identity_key`](Self::identity_key), the greater winning. Values
    /// that are one value (the natural 3 and the float 3.0) hash alike,
    /// values of different types never do, and no writer can choose a
    /// value to win the tie without searching for one whose hash does,
    /// as no writer can choose a version to win between concurrent
    /// revisions.
    pub fn tiebreak(&self) -> Blake3Hash {
        make_reference(self.identity_key())
    }
}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Value::Float(f) => f.to_le_bytes().hash(state),
            Value::Decimal(n) => n.hash(state),
            Value::Bytes(b) => b.hash(state),
            Value::Entity(e) => e.hash(state),
            Value::Boolean(b) => b.hash(state),
            Value::String(s) => s.hash(state),
            Value::UnsignedInt(u) => u.hash(state),
            Value::SignedInt(i) => i.hash(state),
            Value::Record(r) => r.hash(state),
            Value::Symbol(s) => s.hash(state),
            Value::Composite(c) => c.hash(state),
        }
    }
}

/// The order of two numbers, one of them a decimal, by value.
#[cold]
#[inline(never)]
fn decimal_order(a: &Value, b: &Value) -> Option<Ordering> {
    Some(a.number()?.cmp(&b.number()?))
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Bytes(a), Value::Bytes(b)) => a == b,
            (Value::Entity(a), Value::Entity(b)) => a == b,
            (Value::Boolean(a), Value::Boolean(b)) => a == b,
            (Value::String(a), Value::String(b)) => a == b,
            (Value::UnsignedInt(a), Value::UnsignedInt(b)) => a == b,
            (Value::SignedInt(a), Value::SignedInt(b)) => a == b,
            (Value::Decimal(a), Value::Decimal(b)) => a == b,
            (Value::Float(a), Value::Float(b)) => a.to_le_bytes() == b.to_le_bytes(),
            (Value::Record(a), Value::Record(b)) => a == b,
            (Value::Symbol(a), Value::Symbol(b)) => a == b,
            (Value::Composite(a), Value::Composite(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

pub(crate) fn to_utf8<S>(value: &Value, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let serialized = value.to_utf8();
    serialized.serialize(serializer)
}

pub(crate) fn from_utf8<'de, D>(deserializer: D) -> Result<Value, D::Error>
where
    D: Deserializer<'de>,
{
    String::deserialize(deserializer)?
        .parse()
        .map_err(|error| de::Error::custom(format!("{error}")))
}

impl FromStr for Value {
    type Err = DialogCorpusError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let Some((variant, value)) = s.split_once(':') else {
            return Err(DialogCorpusError::InvalidValue(format!(
                "Unsupported variant or invalid format: \"{}\"",
                s
            )));
        };

        fn to_dialog_error_debug<E>(error: E) -> DialogCorpusError
        where
            E: Debug,
        {
            DialogCorpusError::InvalidValue(format!("{:?}", error))
        }

        fn to_dialog_error<E>(error: E) -> DialogCorpusError
        where
            E: Display,
        {
            DialogCorpusError::InvalidValue(format!("{}", error))
        }

        Ok(match variant {
            "bytes" => Value::Bytes(value.from_base58().map_err(to_dialog_error_debug)?),
            "entity" => Value::Entity(Entity::from_str(value)?),
            "boolean" => Value::Boolean(bool::from_str(value).map_err(to_dialog_error)?),
            "string" => Value::String(value.to_owned()),
            "uint" => Value::UnsignedInt(value.parse().map_err(to_dialog_error)?),
            "sint" => Value::SignedInt(value.parse().map_err(to_dialog_error)?),
            "decimal" => Value::Decimal(value.parse().map_err(to_dialog_error)?),
            "float" => {
                let float: f64 = value.parse().map_err(to_dialog_error)?;
                if float.is_nan() {
                    return Err(DialogCorpusError::InvalidValue("NaN is not a value".into()));
                }
                Value::Float(float)
            }
            "record" => Value::Record(value.from_base58().map_err(to_dialog_error_debug)?),
            "attribute" => Value::Symbol(Relation::from_str(value)?),
            "composite" => Value::Composite(Composite::from_bytes(
                &value.from_base58().map_err(to_dialog_error_debug)?,
            )?),
            _ => {
                return Err(DialogCorpusError::InvalidValue(
                    "Value part of serialized string is empty".into(),
                ));
            }
        })
    }
}

impl TryFrom<(ValueDataType, Vec<u8>)> for Value {
    type Error = DialogCorpusError;

    fn try_from((value_data_type, value): (ValueDataType, Vec<u8>)) -> Result<Self, Self::Error> {
        Ok(match value_data_type {
            // A sized number type's value is held as its storage type.
            view @ (ValueDataType::U8
            | ValueDataType::U16
            | ValueDataType::U32
            | ValueDataType::U64
            | ValueDataType::U128
            | ValueDataType::I8
            | ValueDataType::I16
            | ValueDataType::I32
            | ValueDataType::I64
            | ValueDataType::I128
            | ValueDataType::F32
            | ValueDataType::F64) => return Value::try_from((view.storage(), value)),
            // No value is stored as `number:` itself: each number keeps the
            // type that holds it.
            ValueDataType::Number => {
                return Err(DialogCorpusError::InvalidValue(
                    "`number:` is not the type of a stored value".to_string(),
                ));
            }
            ValueDataType::Decimal | ValueDataType::DecimalPlaces(_) => {
                let n = Number::decode(&value)
                    .map_err(|e| DialogCorpusError::InvalidValue(e.to_string()))?;
                let decimal = Value::decimal(n)
                    .map_err(|e| DialogCorpusError::InvalidValue(e.to_string()))?;
                // `Value::decimal` refused a non-finite number. A stored
                // decimal past the place limit, which no `decimal:` read
                // holds, is a peer's and still decodes, so the replica
                // holding it reads the rest (#1159).
                if matches!(value_data_type, ValueDataType::DecimalPlaces(_))
                    && !value_data_type.holds(&decimal)
                {
                    return Err(DialogCorpusError::InvalidValue(
                        "invalid decimal payload".into(),
                    ));
                }
                decimal
            }
            ValueDataType::Bytes => Value::Bytes(value),
            ValueDataType::Entity => Value::Entity(Entity::try_from(value)?),
            // TODO: How strictly validated must a bool representation be?
            ValueDataType::Boolean => match value.first() {
                Some(byte) if value.len() == 1 => Value::Boolean(*byte != 0),
                _ => {
                    return Err(DialogCorpusError::InvalidValue(format!(
                        "Wrong byte length for boolean (expected 1, got {})",
                        value.len()
                    )));
                }
            },
            ValueDataType::String => match String::from_utf8(value) {
                Ok(value) => Value::String(value),
                Err(error) => {
                    return Err(DialogCorpusError::InvalidValue(format!(
                        "Not a valid UTF-8 string: {error}"
                    )));
                }
            },
            // TODO: Use a different encoding strategy for numerics? Varint for
            // integer? What about floats?
            ValueDataType::UnsignedInt => Value::UnsignedInt(u128::from_le_bytes(
                value.try_into().map_err(|value: Vec<u8>| {
                    DialogCorpusError::InvalidValue(format!(
                        "Wrong number of bytes for u128 (expected 16, got {})",
                        value.len()
                    ))
                })?,
            )),
            ValueDataType::SignedInt => Value::SignedInt(i128::from_le_bytes(
                value.try_into().map_err(|value: Vec<u8>| {
                    DialogCorpusError::InvalidValue(format!(
                        "Wrong number of bytes for i128 (expected 16, got {})",
                        value.len()
                    ))
                })?,
            )),
            ValueDataType::Float => Value::Float(f64::from_le_bytes(value.try_into().map_err(
                |value: Vec<u8>| {
                    DialogCorpusError::InvalidValue(format!(
                        "Wrong number of bytes for f64 (expected 8, got {})",
                        value.len()
                    ))
                },
            )?)),
            // A record is opaque bytes at this layer; interpretation is the
            // reader's concern (see e.g. `history::RevisionRecord`). Its byte
            // representation is its raw bytes (`to_bytes` returns them
            // verbatim), so reconstruction is the identity. This is also the
            // spilled-value read-back path: a record above the inline
            // threshold must round-trip, not panic.
            ValueDataType::Record => Value::Record(value),
            // A composite's bytes are its canonical encoding, checked as they
            // are read: the spilled-value read-back path among others.
            ValueDataType::Composite
            | ValueDataType::Map
            | ValueDataType::CompositeRecord
            | ValueDataType::Tuple
            | ValueDataType::List => {
                let value = Value::Composite(Composite::from_bytes(&value)?);
                if !value_data_type.holds(&value) {
                    return Err(DialogCorpusError::InvalidValue(format!(
                        "{value:?} is not a {}",
                        value_data_type.uri()
                    )));
                }
                value
            }
            ValueDataType::Symbol => match String::from_utf8(value) {
                Ok(value) => Value::Symbol(Relation::try_from(
                    value.split('\u{0000}').take(1).collect::<String>(),
                )?),
                Err(error) => {
                    return Err(DialogCorpusError::InvalidValue(format!(
                        "Not a valid UTF-8 string: {error}"
                    )));
                }
            },
        })
    }
}

impl TryFrom<Value> for Relation {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Symbol(attribute) => Ok(attribute),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::Symbol,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for Entity {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Entity(entity) => Ok(entity),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::Entity,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for String {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::String(string) => Ok(string),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::String,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for bool {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Boolean(boolean) => Ok(boolean),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::Boolean,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for usize {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::UnsignedInt(uint) => usize::try_from(uint).map_err(|_| {
                TypeError::TypeMismatch(ValueDataType::UnsignedInt, value.data_type())
            }),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::UnsignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for u128 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::UnsignedInt(uint) => Ok(uint),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::UnsignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for u64 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::UnsignedInt(uint) => u64::try_from(uint).map_err(|_| {
                TypeError::TypeMismatch(ValueDataType::UnsignedInt, value.data_type())
            }),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::UnsignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for u32 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::UnsignedInt(uint) => u32::try_from(uint).map_err(|_| {
                TypeError::TypeMismatch(ValueDataType::UnsignedInt, value.data_type())
            }),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::UnsignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for u16 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::UnsignedInt(uint) => u16::try_from(uint).map_err(|_| {
                TypeError::TypeMismatch(ValueDataType::UnsignedInt, value.data_type())
            }),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::UnsignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for u8 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::UnsignedInt(uint) => u8::try_from(uint).map_err(|_| {
                TypeError::TypeMismatch(ValueDataType::UnsignedInt, value.data_type())
            }),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::UnsignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for isize {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::SignedInt(uint) => isize::try_from(uint)
                .map_err(|_| TypeError::TypeMismatch(ValueDataType::SignedInt, value.data_type())),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::UnsignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for i128 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::SignedInt(sint) => Ok(sint),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::SignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for i64 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::SignedInt(sint) => i64::try_from(sint)
                .map_err(|_| TypeError::TypeMismatch(ValueDataType::SignedInt, value.data_type())),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::SignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for i32 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::SignedInt(sint) => i32::try_from(sint)
                .map_err(|_| TypeError::TypeMismatch(ValueDataType::SignedInt, value.data_type())),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::SignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for i16 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::SignedInt(sint) => i16::try_from(sint)
                .map_err(|_| TypeError::TypeMismatch(ValueDataType::SignedInt, value.data_type())),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::SignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for i8 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::SignedInt(sint) => i8::try_from(sint)
                .map_err(|_| TypeError::TypeMismatch(ValueDataType::SignedInt, value.data_type())),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::SignedInt,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for f64 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Float(float) => Ok(float),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::Float,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for f32 {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Float(float) => Ok(float as f32),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::Float,
                value.data_type(),
            )),
        }
    }
}

impl TryFrom<Value> for Composite {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Composite(composite) => Ok(composite),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::Composite,
                value.data_type(),
            )),
        }
    }
}

impl From<Composite> for Value {
    fn from(value: Composite) -> Self {
        Value::Composite(value)
    }
}

impl TryFrom<Value> for Vec<u8> {
    type Error = TypeError;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        match value {
            Value::Bytes(bytes) => Ok(bytes),
            _ => Err(TypeError::TypeMismatch(
                ValueDataType::Bytes,
                value.data_type(),
            )),
        }
    }
}

impl From<Vec<u8>> for Value {
    fn from(value: Vec<u8>) -> Self {
        Value::Bytes(value)
    }
}

impl From<Entity> for Value {
    fn from(value: Entity) -> Self {
        Value::Entity(value)
    }
}

impl From<bool> for Value {
    fn from(value: bool) -> Self {
        Value::Boolean(value)
    }
}

impl From<String> for Value {
    fn from(value: String) -> Self {
        Value::String(value)
    }
}

impl From<u128> for Value {
    fn from(value: u128) -> Self {
        Value::UnsignedInt(value)
    }
}

impl From<u64> for Value {
    fn from(value: u64) -> Self {
        Value::UnsignedInt(value.into())
    }
}

impl From<u32> for Value {
    fn from(value: u32) -> Self {
        Value::UnsignedInt(value.into())
    }
}

impl From<u16> for Value {
    fn from(value: u16) -> Self {
        Value::UnsignedInt(value.into())
    }
}

impl From<u8> for Value {
    fn from(value: u8) -> Self {
        Value::UnsignedInt(value.into())
    }
}

impl From<i128> for Value {
    fn from(value: i128) -> Self {
        Value::SignedInt(value)
    }
}

impl From<i64> for Value {
    fn from(value: i64) -> Self {
        Value::SignedInt(value.into())
    }
}

impl From<i32> for Value {
    fn from(value: i32) -> Self {
        Value::SignedInt(value.into())
    }
}

impl From<i16> for Value {
    fn from(value: i16) -> Self {
        Value::SignedInt(value.into())
    }
}

impl From<i8> for Value {
    fn from(value: i8) -> Self {
        Value::SignedInt(value.into())
    }
}

impl From<f64> for Value {
    fn from(value: f64) -> Self {
        Value::Float(value)
    }
}

impl From<f32> for Value {
    fn from(value: f32) -> Self {
        Value::Float(value.into())
    }
}

impl From<Relation> for Value {
    fn from(value: Relation) -> Self {
        Value::Symbol(value)
    }
}

impl From<usize> for Value {
    fn from(value: usize) -> Self {
        Value::UnsignedInt(value as u128)
    }
}

impl PartialEq<Value> for Entity {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::Entity(entity) => self == entity,
            _ => false,
        }
    }
}

impl PartialEq<Value> for Relation {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::Symbol(attr) => self == attr,
            _ => false,
        }
    }
}

impl PartialEq<Value> for String {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::String(s) => self == s,
            _ => false,
        }
    }
}

impl PartialEq<Value> for bool {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::Boolean(b) => self == b,
            _ => false,
        }
    }
}

impl PartialEq<Value> for u128 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::UnsignedInt(u) => self == u,
            _ => false,
        }
    }
}

impl PartialEq<Value> for u64 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::UnsignedInt(u) => *self as u128 == *u,
            _ => false,
        }
    }
}

impl PartialEq<Value> for u32 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::UnsignedInt(u) => *self as u128 == *u,
            _ => false,
        }
    }
}

impl PartialEq<Value> for u16 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::UnsignedInt(u) => *self as u128 == *u,
            _ => false,
        }
    }
}

impl PartialEq<Value> for u8 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::UnsignedInt(u) => *self as u128 == *u,
            _ => false,
        }
    }
}

impl PartialEq<Value> for i128 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::SignedInt(i) => self == i,
            _ => false,
        }
    }
}

impl PartialEq<Value> for i64 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::SignedInt(i) => *self as i128 == *i,
            _ => false,
        }
    }
}

impl PartialEq<Value> for i32 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::SignedInt(i) => *self as i128 == *i,
            _ => false,
        }
    }
}

impl PartialEq<Value> for i16 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::SignedInt(i) => *self as i128 == *i,
            _ => false,
        }
    }
}

impl PartialEq<Value> for i8 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::SignedInt(i) => *self as i128 == *i,
            _ => false,
        }
    }
}

impl PartialEq<Value> for f64 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::Float(f) => self == f,
            _ => false,
        }
    }
}

impl PartialEq<Value> for f32 {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::Float(f) => *self as f64 == *f,
            _ => false,
        }
    }
}

impl PartialEq<Value> for Vec<u8> {
    fn eq(&self, other: &Value) -> bool {
        match other {
            Value::Bytes(bytes) => self == bytes,
            _ => false,
        }
    }
}

impl From<&Value> for ValueDataType {
    fn from(value: &Value) -> Self {
        value.data_type()
    }
}

impl From<Value> for ValueDataType {
    fn from(value: Value) -> Self {
        Self::from(&value)
    }
}

pub use dialog_search_tree::NUMBER_BAND;

/// [`ValueDataType`] embodies all types that are able to be represented
/// as a [`Value`].
///
/// A type is named by an entity: `text:`, `integer:`, `natural:`,
/// `float:`, `boolean:`, `bytes:`, `entity:`, `symbol:`, `record:` and
/// `composite:`.
/// That is how it is written wherever it is serialized and what an
/// attribute's identity hashes. The names the release before type
/// entities wrote (`Text`, `SignedInteger`, ...) are still read, so
/// what it stored decodes; see [`ValueDataType::legacy_name`].
#[repr(u8)]
#[derive(Default, Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ValueDataType {
    /// A byte buffer: `bytes:`
    #[default]
    Bytes = 0,
    /// An [`Entity`]: `entity:`
    Entity = 1,
    /// A boolean: `boolean:`
    Boolean = 2,
    /// A UTF-8 string: `text:`
    String = 3,
    /// A 128-bit unsigned integer: `natural:`
    UnsignedInt = 4,
    /// A 128-bit signed integer: `integer:`
    SignedInt = 5,
    /// A floating point number: `float:`
    Float = 6,
    /// TBD structured data (flatbuffers?): `record:`
    Record = 7,
    /// A symbol type, used to distinguish attributes from other
    /// strings: `symbol:`
    Symbol = 8,
    /// Any number, natural, integer or float, as it is: `number:`. The
    /// other number types are views of it (see [`Value::viewed_as`]). No
    /// [`Value`] is of this type itself: it is what an attribute declares to
    /// hold numbers of every type, and the index band a tree whose manifest
    /// sets `value_encoding` to [`NUMBER_BAND`] keys every number in, in
    /// dialog-number's encoding.
    Number = 9,
    /// A natural number that fits in 8 bits: `natural:8`. A sized number
    /// type names its kind and its width; like `natural:`, `integer:` and
    /// `float:`, which have no width, it is a view of
    /// [`Number`](Self::Number) (see
    /// [`Value::viewed_as`]), never a type of a stored value, which is
    /// held under the view's storage type ([`Self::storage`]).
    U8 = 10,
    /// A natural number that fits in 16 bits: `natural:16`.
    U16 = 11,
    /// A natural number that fits in 32 bits: `natural:32`.
    U32 = 12,
    /// A natural number that fits in 64 bits: `natural:64`.
    U64 = 13,
    /// A natural number that fits in 128 bits: `natural:128`.
    U128 = 14,
    /// An integer that fits in 8 bits: `integer:8`.
    I8 = 15,
    /// An integer that fits in 16 bits: `integer:16`.
    I16 = 16,
    /// An integer that fits in 32 bits: `integer:32`.
    I32 = 17,
    /// An integer that fits in 64 bits: `integer:64`.
    I64 = 18,
    /// An integer that fits in 128 bits: `integer:128`.
    I128 = 19,
    /// A number read as the nearest single-precision float: `float:32`.
    F32 = 20,
    /// A number read as the nearest double-precision float: `float:64`.
    F64 = 21,
    /// Any composite, a map, a tuple, a list or a set: `composite:` (see [`Composite`]).
    /// The band every composite is keyed under, as every number is keyed
    /// under [`Number`](Self::Number).
    Composite = 22,
    /// A map, a record or any other: `composite:map`. Types a slot, never
    /// a key.
    Map = 23,
    /// A record, the sub-band of the map whose every key is an attribute:
    /// `composite:record`. Types a slot, never a key.
    CompositeRecord = 24,
    /// A list: `composite:list`, and a set, its members in their
    /// order, each once. Types a slot, never a key.
    List = 25,
    /// Any finite decimal, including whole numbers.
    Decimal = 27,
    /// Decimal view with a specified number of fractional places.
    DecimalPlaces(u32) = 28,
    /// A tuple, `[a b]`: `composite:tuple`. Types a slot, never a key.
    Tuple = 29,
}

/// No variant takes [`ValueDataType::ATOM_REFERENCE`]'s byte.
const _: () = {
    let mut at = 0;
    while at < ValueDataType::ALL.len() {
        assert!(ValueDataType::ALL[at].byte() != ValueDataType::ATOM_REFERENCE);
        at += 1;
    }
};

impl ValueDataType {
    /// The byte a slot in a [`Composite`]'s body starts with when it refers
    /// to a scalar in the composite's table of atoms, by its place there.
    ///
    /// It is reserved beside the type bytes so that no type ever takes it: a
    /// body slot is either this or [`Composite`](Self::Composite), and a
    /// reader tells them apart by the byte alone. It is not a type: no value
    /// is of it, no fact holds it, and a key whose value starts with it does
    /// not parse.
    pub const ATOM_REFERENCE: u8 = 26;

    /// Stable storage tag. Scaled declarations share their storage tag.
    #[inline]
    pub const fn byte(self) -> u8 {
        match self {
            Self::Bytes => 0,
            Self::Entity => 1,
            Self::Boolean => 2,
            Self::String => 3,
            Self::UnsignedInt => 4,
            Self::SignedInt => 5,
            Self::Float => 6,
            Self::Record => 7,
            Self::Symbol => 8,
            Self::Number => 9,
            Self::U8 => 10,
            Self::U16 => 11,
            Self::U32 => 12,
            Self::U64 => 13,
            Self::U128 => 14,
            Self::I8 => 15,
            Self::I16 => 16,
            Self::I32 => 17,
            Self::I64 => 18,
            Self::I128 => 19,
            Self::F32 => 20,
            Self::F64 => 21,
            Self::Composite => 22,
            Self::Map => 23,
            Self::CompositeRecord => 24,
            Self::List => 25,
            Self::Decimal | Self::DecimalPlaces(_) => 27,
            Self::Tuple => 29,
        }
    }

    /// Every unparameterized type, in discriminant order.
    pub const ALL: [ValueDataType; 28] = [
        ValueDataType::Bytes,
        ValueDataType::Entity,
        ValueDataType::Boolean,
        ValueDataType::String,
        ValueDataType::UnsignedInt,
        ValueDataType::SignedInt,
        ValueDataType::Float,
        ValueDataType::Record,
        ValueDataType::Symbol,
        ValueDataType::Number,
        ValueDataType::U8,
        ValueDataType::U16,
        ValueDataType::U32,
        ValueDataType::U64,
        ValueDataType::U128,
        ValueDataType::I8,
        ValueDataType::I16,
        ValueDataType::I32,
        ValueDataType::I64,
        ValueDataType::I128,
        ValueDataType::F32,
        ValueDataType::F64,
        ValueDataType::Composite,
        ValueDataType::Map,
        ValueDataType::CompositeRecord,
        ValueDataType::List,
        ValueDataType::Decimal,
        ValueDataType::Tuple,
    ];

    /// The entity that names this type, such as `text:`.
    pub fn uri(&self) -> Cow<'static, str> {
        Cow::Borrowed(match self {
            Self::Decimal => "decimal:",
            Self::DecimalPlaces(scale) => return Cow::Owned(format!("decimal:{scale}")),
            ValueDataType::Bytes => "bytes:",
            ValueDataType::Entity => "entity:",
            ValueDataType::Boolean => "boolean:",
            ValueDataType::String => "text:",
            ValueDataType::UnsignedInt => "natural:",
            ValueDataType::SignedInt => "integer:",
            ValueDataType::Float => "float:",
            ValueDataType::Record => "record:",
            ValueDataType::Symbol => "symbol:",
            ValueDataType::Number => "number:",
            ValueDataType::U8 => "natural:8",
            ValueDataType::U16 => "natural:16",
            ValueDataType::U32 => "natural:32",
            ValueDataType::U64 => "natural:64",
            ValueDataType::U128 => "natural:128",
            ValueDataType::I8 => "integer:8",
            ValueDataType::I16 => "integer:16",
            ValueDataType::I32 => "integer:32",
            ValueDataType::I64 => "integer:64",
            ValueDataType::I128 => "integer:128",
            ValueDataType::F32 => "float:32",
            ValueDataType::F64 => "float:64",
            ValueDataType::Composite => "composite:",
            ValueDataType::Map => "composite:map",
            ValueDataType::CompositeRecord => "composite:record",
            ValueDataType::List => "composite:list",
            ValueDataType::Tuple => "composite:tuple",
        })
    }

    /// The name the release before type entities wrote for this type,
    /// which identities it computed hash.
    pub fn legacy_name(&self) -> Cow<'static, str> {
        Cow::Borrowed(match self {
            Self::Decimal => "decimal:",
            Self::DecimalPlaces(scale) => return Cow::Owned(format!("decimal:{scale}")),
            ValueDataType::Bytes => "Bytes",
            ValueDataType::Entity => "Entity",
            ValueDataType::Boolean => "Boolean",
            ValueDataType::String => "Text",
            ValueDataType::UnsignedInt => "UnsignedInteger",
            ValueDataType::SignedInt => "SignedInteger",
            ValueDataType::Float => "Float",
            ValueDataType::Record => "Record",
            ValueDataType::Symbol => "Symbol",
            ValueDataType::Number => "Number",
            ValueDataType::U8 => "natural:8",
            ValueDataType::U16 => "natural:16",
            ValueDataType::U32 => "natural:32",
            ValueDataType::U64 => "natural:64",
            ValueDataType::U128 => "natural:128",
            ValueDataType::I8 => "integer:8",
            ValueDataType::I16 => "integer:16",
            ValueDataType::I32 => "integer:32",
            ValueDataType::I64 => "integer:64",
            ValueDataType::I128 => "integer:128",
            ValueDataType::F32 => "float:32",
            ValueDataType::F64 => "float:64",
            ValueDataType::Composite => "composite:",
            ValueDataType::Map => "composite:map",
            ValueDataType::CompositeRecord => "composite:record",
            ValueDataType::List => "composite:list",
            ValueDataType::Tuple => "composite:tuple",
        })
    }

    /// The type `name` names: its entity (`text:`), or the name the
    /// release before type entities wrote (`Text`).
    pub fn named(name: &str) -> Option<Self> {
        if let Some(text) = name.strip_prefix("decimal:").filter(|s| !s.is_empty()) {
            let scale = text.parse::<u32>().ok()?;
            return (text == scale.to_string()).then_some(Self::DecimalPlaces(scale));
        }
        // Matched on the text rather than searched for among the names of
        // every type: each field of a query read from its description
        // names its type here.
        Some(match name {
            "bytes:" | "Bytes" => Self::Bytes,
            "entity:" | "Entity" => Self::Entity,
            "boolean:" | "Boolean" => Self::Boolean,
            "text:" | "Text" => Self::String,
            "natural:" | "UnsignedInteger" => Self::UnsignedInt,
            "integer:" | "SignedInteger" => Self::SignedInt,
            "float:" | "Float" => Self::Float,
            "record:" | "Record" => Self::Record,
            "symbol:" | "Symbol" => Self::Symbol,
            "number:" | "Number" => Self::Number,
            "natural:8" => Self::U8,
            "natural:16" => Self::U16,
            "natural:32" => Self::U32,
            "natural:64" => Self::U64,
            "natural:128" => Self::U128,
            "integer:8" => Self::I8,
            "integer:16" => Self::I16,
            "integer:32" => Self::I32,
            "integer:64" => Self::I64,
            "integer:128" => Self::I128,
            "float:32" => Self::F32,
            "float:64" => Self::F64,
            "composite:" => Self::Composite,
            "composite:map" => Self::Map,
            "composite:record" => Self::CompositeRecord,
            "composite:list" => Self::List,
            "composite:tuple" => Self::Tuple,
            "decimal:" => Self::Decimal,
            _ => return None,
        })
    }
}

impl Serialize for ValueDataType {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.uri())
    }
}

impl<'de> Deserialize<'de> for ValueDataType {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Named;
        impl de::Visitor<'_> for Named {
            type Value = ValueDataType;
            fn expecting(&self, formatter: &mut Formatter<'_>) -> FmtResult {
                formatter.write_str("a type entity such as `text:`")
            }
            fn visit_str<E: de::Error>(self, name: &str) -> Result<ValueDataType, E> {
                ValueDataType::named(name)
                    .ok_or_else(|| E::custom(format!("`{name}` names no type")))
            }
        }
        deserializer.deserialize_str(Named)
    }
}

impl ValueDataType {
    /// The type a value of this type is stored as: a sized number type's
    /// natural, integer or float, and any other type itself.
    pub fn storage(self) -> Self {
        match self {
            ValueDataType::U8
            | ValueDataType::U16
            | ValueDataType::U32
            | ValueDataType::U64
            | ValueDataType::U128 => ValueDataType::UnsignedInt,
            ValueDataType::I8
            | ValueDataType::I16
            | ValueDataType::I32
            | ValueDataType::I64
            | ValueDataType::I128 => ValueDataType::SignedInt,
            ValueDataType::F32 | ValueDataType::F64 => ValueDataType::Float,
            Self::DecimalPlaces(_) => Self::Decimal,
            // A record is held as the map it is.
            ValueDataType::CompositeRecord => ValueDataType::Map,
            other => other,
        }
    }

    /// Whether every number this sized number type holds, `other` holds
    /// too: `natural:8` nests in `natural:16`, `integer:16` and `float:32`; `float:32` in `float:64`.
    pub fn nests_in(self, other: ValueDataType) -> bool {
        fn bits(view: ValueDataType) -> u32 {
            match view {
                ValueDataType::U8 | ValueDataType::I8 => 8,
                ValueDataType::U16 | ValueDataType::I16 => 16,
                ValueDataType::U32 | ValueDataType::I32 | ValueDataType::F32 => 32,
                ValueDataType::U64 | ValueDataType::I64 | ValueDataType::F64 => 64,
                _ => 128,
            }
        }
        use ValueDataType::{F32, F64, Float, SignedInt, UnsignedInt};
        if self == other {
            return true;
        }
        if let (Self::DecimalPlaces(a), Self::DecimalPlaces(b)) = (self, other) {
            return a <= b;
        }
        match (self.storage(), other.storage()) {
            (UnsignedInt, UnsignedInt) | (SignedInt, SignedInt) => bits(self) <= bits(other),
            (UnsignedInt, SignedInt) => bits(self) < bits(other),
            (Float, Float) => self == F32 && other == F64,
            // A float holds a whole number exactly while it fits in its
            // significand: 24 bits for `float:32`, 53 for `float:64`.
            (UnsignedInt | SignedInt, Float) => match other {
                F32 => bits(self) <= 16,
                F64 => bits(self) <= 32,
                _ => false,
            },
            _ => false,
        }
    }

    /// Whether this is a sized number type (`natural:8` through `float:64`).
    pub fn is_view(self) -> bool {
        matches!(
            self,
            Self::DecimalPlaces(_)
                | ValueDataType::U8
                | ValueDataType::U16
                | ValueDataType::U32
                | ValueDataType::U64
                | ValueDataType::U128
                | ValueDataType::I8
                | ValueDataType::I16
                | ValueDataType::I32
                | ValueDataType::I64
                | ValueDataType::I128
                | ValueDataType::F32
                | ValueDataType::F64
        )
    }

    /// Whether this is one of the composite types: `composite:` and the
    /// map, the record, the tuple and the list in its band.
    pub fn is_composite(self) -> bool {
        matches!(
            self,
            ValueDataType::Composite
                | ValueDataType::Map
                | ValueDataType::CompositeRecord
                | ValueDataType::Tuple
                | ValueDataType::List
        )
    }

    /// Whether a value of this type holds `value` exactly: one of its own
    /// type, any number where this is [`Number`](Self::Number), and for a
    /// number type a number its view reads unchanged, so a write through
    /// `natural:8` takes 255, the float 255.0 included, and refuses 256 and
    /// 2.5; `float:` takes the natural 3 and `natural:` the float 3.0, each
    /// being the number the view reads.
    pub fn holds(self, value: &Value) -> bool {
        // NaN is not a value, so no type holds it.
        if matches!(value, Value::Float(float) if float.is_nan()) {
            return false;
        }
        if self == ValueDataType::Number {
            return value.data_type().is_number();
        }
        if self.is_number() {
            return value.data_type().is_number()
                && value
                    .clone()
                    .viewed_as(self)
                    .is_some_and(|viewed| viewed.same_number(value));
        }
        // The composite types last and out of line, so the scalar types'
        // check is the one main makes.
        if self.is_composite() {
            return self.holds_composite(value);
        }
        value.data_type() == self
    }

    /// [`holds`](Self::holds) for the composite types: any composite for
    /// `composite:`, and the kind each other one names.
    #[cold]
    #[inline(never)]
    fn holds_composite(self, value: &Value) -> bool {
        let Value::Composite(composite) = value else {
            return false;
        };
        match self {
            ValueDataType::Map => composite.is_map(),
            ValueDataType::CompositeRecord => composite.is_record(),
            ValueDataType::Tuple => composite.is_tuple(),
            ValueDataType::List => composite.is_list() || composite.is_set(),
            _ => true,
        }
    }

    /// Whether a write of `is` under `cardinality`, by an attribute declared
    /// of this type, is compared with its cell through the type: a number, of
    /// a type that reads numbers as its own, in a relation of one value.
    pub fn compares(self, is: &Value, cardinality: Cardinality) -> bool {
        cardinality.elects()
            && self.is_number()
            && self != Self::Number
            && is.data_type().is_number()
    }

    /// Whether this is one of the number types.
    #[inline]
    pub fn is_number(self) -> bool {
        matches!(
            self,
            ValueDataType::UnsignedInt
                | ValueDataType::SignedInt
                | ValueDataType::Float
                | ValueDataType::Number
                | Self::Decimal
        ) || self.is_view()
    }

    /// The type byte an index key carries for values of this type under a
    /// tree's `value_encoding`: in the [`NUMBER_BAND`] every number is keyed
    /// as [`Number`](Self::Number); otherwise each number type keeps its own
    /// band. A sized number type is keyed as its storage type's band.
    pub fn band(self, value_encoding: u32) -> Self {
        match self.storage() {
            // Even in a tree with separate integer and float bands,
            // decimal keys use the existing self-delimiting number slot.
            Self::Decimal => Self::Number,
            ValueDataType::UnsignedInt | ValueDataType::SignedInt | ValueDataType::Float
                if value_encoding == NUMBER_BAND =>
            {
                ValueDataType::Number
            }
            // Every composite is keyed in the composite's band (a record's
            // storage is the map's).
            ValueDataType::Map | ValueDataType::Tuple | ValueDataType::List => {
                ValueDataType::Composite
            }
            other => other,
        }
    }

    /// The smallest [`ValueDataType`] in discriminant order
    pub fn min() -> Self {
        ValueDataType::Bytes
    }

    /// The largest [`ValueDataType`] an index key carries. The sized
    /// number types type slots, never keys.
    pub fn max() -> Self {
        ValueDataType::Composite
    }

    /// Check if the given value is of this type.
    pub fn check(&self, value: &Value) -> Result<(), TypeError> {
        if self.holds(value) {
            return Ok(());
        }
        let other = value.data_type();
        self.unify(&other).and(Ok(()))
    }

    /// Unifies this type with the other type.
    pub fn unify(&self, other: &ValueDataType) -> Result<ValueDataType, TypeError> {
        if self != other {
            Err(TypeError::TypeMismatch(*self, *other))
        } else {
            Ok(*self)
        }
    }
}

impl Display for ValueDataType {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            ValueDataType::Bytes => write!(f, "Bytes"),
            ValueDataType::Entity => write!(f, "Entity"),
            ValueDataType::Boolean => write!(f, "Boolean"),
            ValueDataType::String => write!(f, "String"),
            ValueDataType::UnsignedInt => write!(f, "UnsignedInt"),
            ValueDataType::SignedInt => write!(f, "SignedInt"),
            ValueDataType::Float => write!(f, "Float"),
            ValueDataType::Record => write!(f, "Record"),
            ValueDataType::Symbol => write!(f, "Symbol"),
            ValueDataType::Number => write!(f, "Number"),
            ValueDataType::Composite => write!(f, "Composite"),
            ValueDataType::Map => write!(f, "Map"),
            ValueDataType::CompositeRecord => write!(f, "CompositeRecord"),
            ValueDataType::List => write!(f, "List"),
            ValueDataType::Tuple => write!(f, "Tuple"),
            view => write!(f, "{}", view.uri()),
        }
    }
}

impl From<u8> for ValueDataType {
    #[inline]
    fn from(value: u8) -> Self {
        Self::from(&value)
    }
}

impl From<&u8> for ValueDataType {
    #[inline]
    fn from(value: &u8) -> Self {
        match value {
            0 => ValueDataType::Bytes,
            1 => ValueDataType::Entity,
            2 => ValueDataType::Boolean,
            3 => ValueDataType::String,
            4 => ValueDataType::UnsignedInt,
            5 => ValueDataType::SignedInt,
            6 => ValueDataType::Float,
            7 => ValueDataType::Record,
            8 => ValueDataType::Symbol,
            9 => ValueDataType::Number,
            22 => ValueDataType::Composite,
            23 => ValueDataType::Map,
            24 => ValueDataType::CompositeRecord,
            25 => ValueDataType::List,
            27 => ValueDataType::Decimal,
            29 => ValueDataType::Tuple,
            // A lossy fallback for infallible callers; the key-parse path
            // rejects unknown discriminants before reaching this (see
            // `varkey::value_payload_len`), so no persisted-byte path relies
            // on the default.
            _ => ValueDataType::Bytes,
        }
    }
}

impl From<ValueDataType> for u8 {
    #[inline]
    fn from(value: ValueDataType) -> Self {
        value.byte()
    }
}

impl From<String> for ValueDataType {
    fn from(_: String) -> Self {
        Self::String
    }
}

impl From<bool> for ValueDataType {
    fn from(_value: bool) -> Self {
        Self::Boolean
    }
}

impl From<ValueDataType> for PhantomData<ValueDataType> {
    fn from(_value: ValueDataType) -> Self {
        PhantomData
    }
}

#[cfg(test)]
mod cmp_number_tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use std::cmp::Ordering;

    fn cmp(a: &Value, b: &Value) -> Ordering {
        let forward = a.cmp_number(b).expect("two numbers compare");
        let backward = b.cmp_number(a).expect("two numbers compare");
        assert_eq!(forward, backward.reverse(), "{a:?} against {b:?}");
        forward
    }

    /// Integers either side of `2^53` against the floats around them: a
    /// float there is a whole number, and the integers it cannot hold
    /// order by their value against it.
    #[dialog_common::test]
    fn it_orders_whole_numbers_around_two_to_the_fifty_three_against_floats() {
        let exact: u128 = 1 << 53;
        let float = exact as f64;
        assert_eq!(
            cmp(&Value::UnsignedInt(exact), &Value::Float(float)),
            Ordering::Equal
        );
        assert_eq!(
            cmp(&Value::UnsignedInt(exact - 1), &Value::Float(float)),
            Ordering::Less
        );
        assert_eq!(
            cmp(&Value::UnsignedInt(exact + 1), &Value::Float(float)),
            Ordering::Greater
        );
        assert_eq!(
            cmp(&Value::UnsignedInt(exact + 2), &Value::Float(float + 2.0)),
            Ordering::Equal
        );
        assert_eq!(
            cmp(&Value::UnsignedInt(exact + 1), &Value::Float(float + 2.0)),
            Ordering::Less
        );
        let negative = -(exact as i128);
        assert_eq!(
            cmp(&Value::SignedInt(negative), &Value::Float(-float)),
            Ordering::Equal
        );
        assert_eq!(
            cmp(&Value::SignedInt(negative - 1), &Value::Float(-float)),
            Ordering::Less
        );
        assert_eq!(
            cmp(&Value::SignedInt(negative + 1), &Value::Float(-float)),
            Ordering::Greater
        );
    }

    /// `u64::MAX` and `i64::MIN` against the floats nearest them. Past
    /// `2^53` a float is the decimal it prints as, as the band keys it:
    /// `2^64` is 18446744073709552000, greater than `u64::MAX`, and
    /// `-2^63` is -9223372036854776000, less than `i64::MIN`, so the
    /// order is the order their keys sort in.
    #[dialog_common::test]
    fn it_orders_the_widest_machine_integers_against_floats() {
        let two_to_the_64 = 18_446_744_073_709_551_616.0;
        let minus_two_to_the_63 = -9_223_372_036_854_775_808.0;
        assert_eq!(
            cmp(
                &Value::UnsignedInt(u64::MAX as u128),
                &Value::Float(two_to_the_64)
            ),
            Ordering::Less
        );
        assert_eq!(
            cmp(
                &Value::UnsignedInt(18_446_744_073_709_552_000),
                &Value::Float(two_to_the_64)
            ),
            Ordering::Equal
        );
        assert_eq!(
            cmp(
                &Value::SignedInt(i64::MIN as i128),
                &Value::Float(minus_two_to_the_63)
            ),
            Ordering::Greater
        );
        assert_eq!(
            cmp(
                &Value::SignedInt(-9_223_372_036_854_776_000),
                &Value::Float(minus_two_to_the_63)
            ),
            Ordering::Equal
        );
    }

    /// Zero is `-0.0` and `0.0`; NaN is less than every number and
    /// equal to itself; the infinities bound every number.
    #[dialog_common::test]
    fn it_orders_zero_nan_and_the_infinities() {
        assert_eq!(
            cmp(&Value::UnsignedInt(0), &Value::Float(-0.0)),
            Ordering::Equal
        );
        assert_eq!(
            cmp(&Value::SignedInt(0), &Value::Float(0.0)),
            Ordering::Equal
        );
        assert_eq!(
            cmp(&Value::Float(-0.0), &Value::Float(0.0)),
            Ordering::Equal
        );
        let nan = Value::Float(f64::NAN);
        assert_eq!(cmp(&nan, &nan), Ordering::Equal);
        for number in [
            Value::UnsignedInt(0),
            Value::UnsignedInt(u128::MAX),
            Value::SignedInt(i128::MIN),
            Value::Float(f64::NEG_INFINITY),
            Value::Float(f64::INFINITY),
        ] {
            assert_eq!(cmp(&nan, &number), Ordering::Less, "NaN against {number:?}");
        }
        let infinity = Value::Float(f64::INFINITY);
        let negative_infinity = Value::Float(f64::NEG_INFINITY);
        for number in [
            Value::UnsignedInt(u128::MAX),
            Value::SignedInt(i128::MIN),
            Value::SignedInt(i128::MAX),
            Value::Float(f64::MAX),
        ] {
            assert_eq!(cmp(&infinity, &number), Ordering::Greater, "{number:?}");
            assert_eq!(
                cmp(&negative_infinity, &number),
                Ordering::Less,
                "{number:?}"
            );
        }
    }

    /// Equal numbers of different types compare equal, and a list of
    /// numbers of every type sorts into one total order.
    #[dialog_common::test]
    fn it_orders_numbers_of_every_type_as_one() {
        assert_eq!(
            cmp(&Value::UnsignedInt(3), &Value::SignedInt(3)),
            Ordering::Equal
        );
        assert_eq!(
            cmp(&Value::UnsignedInt(3), &Value::Float(3.0)),
            Ordering::Equal
        );
        assert_eq!(
            cmp(&Value::SignedInt(-3), &Value::Float(-3.0)),
            Ordering::Equal
        );
        assert_eq!(
            cmp(&Value::UnsignedInt(3), &Value::SignedInt(-5)),
            Ordering::Greater
        );
        assert_eq!(
            cmp(&Value::UnsignedInt(10), &Value::Float(2.5)),
            Ordering::Greater
        );
        let ordered = [
            Value::Float(f64::NAN),
            Value::Float(f64::NEG_INFINITY),
            Value::SignedInt(i128::MIN),
            Value::SignedInt(-5),
            Value::Float(-0.5),
            Value::UnsignedInt(0),
            Value::Float(2.5),
            Value::SignedInt(3),
            Value::UnsignedInt(10),
            Value::UnsignedInt(u128::MAX),
            Value::Float(f64::INFINITY),
        ];
        for (i, a) in ordered.iter().enumerate() {
            for (j, b) in ordered.iter().enumerate() {
                assert_eq!(cmp(a, b), i.cmp(&j), "{a:?} against {b:?}");
            }
        }
    }

    /// The order is the order the band's keys sort in, for numbers of
    /// every type across the range where a float stops holding every
    /// whole number, so a pick and a range scan order numbers alike.
    #[dialog_common::test]
    fn it_orders_numbers_as_their_band_keys_sort() {
        use crate::{NUMBER_BAND, encode_key_value_owned};
        let mut numbers = vec![
            Value::Float(f64::NAN),
            Value::Float(f64::NEG_INFINITY),
            Value::Float(f64::INFINITY),
            Value::Float(-0.0),
            Value::Float(0.5),
            Value::Float(-2.5),
            Value::UnsignedInt(u128::MAX),
            Value::SignedInt(i128::MIN),
        ];
        for exponent in [52u32, 53, 54, 62, 63, 64, 100] {
            let power = 1u128 << exponent;
            for whole in [power - 1, power, power + 1] {
                numbers.push(Value::UnsignedInt(whole));
                numbers.push(Value::SignedInt(-(whole as i128)));
            }
            numbers.push(Value::Float(power as f64));
            numbers.push(Value::Float(-(power as f64)));
        }
        for a in &numbers {
            for b in &numbers {
                let keys = encode_key_value_owned(a, NUMBER_BAND)
                    .cmp(&encode_key_value_owned(b, NUMBER_BAND));
                assert_eq!(cmp(a, b), keys, "{a:?} against {b:?}");
            }
        }
    }

    /// Only two numbers compare.
    #[dialog_common::test]
    fn it_compares_nothing_that_is_not_a_number() {
        assert_eq!(
            Value::UnsignedInt(3).cmp_number(&Value::String("3".into())),
            None
        );
        assert_eq!(
            Value::Boolean(true).cmp_number(&Value::UnsignedInt(1)),
            None
        );
    }
}

#[cfg(test)]
mod deserialize_tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    /// A multi-line text value must deserialize as `Value::String`, byte
    /// for byte — NOT be captured by the untagged enum's `Entity` variant
    /// and mangled through `url::Url` (which strips newlines and
    /// lowercases the leading token). Regression for a corruption where a
    /// text value beginning with a `scheme:`-shaped token (e.g. the
    /// `Tonk-Prose-Version: 1\r\n…` envelope) round-tripped as a broken
    /// entity.
    #[dialog_common::test]
    fn it_deserializes_a_multiline_text_value_as_string() {
        let text = "Tonk-Prose-Version: 1\r\nETag: \"999\"\r\n\r\n# Hello\n\nbody";
        let json = serde_json::to_string(text).expect("serialize");
        let value: Value = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(
            value,
            Value::String(text.to_string()),
            "a multi-line text value must decode as a byte-exact String, not a mangled Entity",
        );
    }

    /// A plain text value with a colon and a space is text, not an entity.
    #[dialog_common::test]
    fn it_deserializes_colon_text_as_string() {
        for text in ["note: buy milk", "value: with colon", "http status: 200"] {
            let json = serde_json::to_string(text).expect("serialize");
            let value: Value = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(value, Value::String(text.to_string()), "{text:?}");
        }
    }

    /// Real entity URIs still deserialize as `Value::Entity` — the fix
    /// only excludes whitespace-bearing strings, which no canonical URI
    /// contains.
    #[dialog_common::test]
    fn it_still_deserializes_entity_uris_as_entity() {
        for uri in [
            "did:key:z6MkhcqMSivySW3g74SchZQBgEUHHR3EQ1uUp4exY9cev6Ug",
            "did:web:cdata.earth",
            "id:prose/doc",
            "db:transient",
        ] {
            let json = serde_json::to_string(uri).expect("serialize");
            let value: Value = serde_json::from_str(&json).expect("deserialize");
            assert!(
                matches!(value, Value::Entity(_)),
                "{uri:?} should decode as an Entity, got {value:?}",
            );
        }
    }

    /// Untagged JSON text in a label's shape decodes as that label
    /// entity, its case kept: `"Note:"` is the label `Note`, where the
    /// release before decoded it as the URI `note:`, lowercased. Text that
    /// is no label and no URI is still text. This pins the behaviour;
    /// it is not chosen here.
    #[dialog_common::test]
    fn it_deserializes_label_shaped_text_as_a_label_entity() {
        for (text, label) in [
            ("Note:", "Note"),
            ("done:", "done"),
            ("on/click:", "on/click"),
        ] {
            let json = serde_json::to_string(text).expect("serialize");
            let value: Value = serde_json::from_str(&json).expect("deserialize");
            let Value::Entity(entity) = &value else {
                panic!("{text:?} should decode as a label entity, got {value:?}");
            };
            assert_eq!(entity.as_str(), text, "{text:?}: case kept");
            assert_eq!(entity.as_label(), Some(label), "{text:?}");
        }
        for text in ["1st:", "a b:", "Note"] {
            let json = serde_json::to_string(text).expect("serialize");
            let value: Value = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(value, Value::String(text.to_string()), "{text:?}");
        }
    }
}

/// What a value's encoding keeps of its type. Bare, variants that share
/// a payload shape share bytes: text and an entity are both strings, a
/// symbol is a string, a signed and an unsigned integer are both
/// integers, and bytes and a record are both byte sequences. Tagged by
/// its type entity, each value decodes as itself and hashes apart from
/// every value of another type.
#[cfg(test)]
mod encoding_tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    /// A decimal past the place limit, from the bytes a peer stored, still
    /// decodes. Every decimal and integer view omits it, `decimal:N` with
    /// room for all its places included, so no view reads it as another
    /// number, and a float view still sees it. A decimal at the limit reads
    /// exactly. `place_limit_tests` in dialog-repository pins the same
    /// through a replica's reads.
    #[dialog_common::test]
    fn a_decimal_past_the_place_limit_decodes_and_reads_as_omitted() {
        let limit = usize::try_from(dialog_number::MAX_DECIMAL_PLACES).unwrap();
        let stored = |places: usize| {
            let number: Number = format!("-0.4{}1", "0".repeat(places - 2)).parse().unwrap();
            Value::try_from((ValueDataType::Decimal, number.to_bytes())).expect("decodes")
        };
        let past = stored(limit + 1);
        for kind in [
            ValueDataType::Decimal,
            ValueDataType::DecimalPlaces(2),
            ValueDataType::DecimalPlaces(u32::MAX),
            ValueDataType::SignedInt,
            ValueDataType::UnsignedInt,
            ValueDataType::I64,
        ] {
            assert_eq!(past.clone().viewed_as(kind), None, "{kind:?}");
        }
        assert_eq!(
            past.clone().viewed_as(ValueDataType::Float),
            Some(Value::Float(-0.4))
        );
        let at = stored(limit);
        assert_eq!(
            at.clone().viewed_as(ValueDataType::DecimalPlaces(2)),
            Some(Value::Decimal(Decimal {
                number: Box::new("-0.41".parse().unwrap()),
                places: Some(2),
            }))
        );
        assert_eq!(
            at.clone().viewed_as(ValueDataType::SignedInt),
            Some(Value::SignedInt(-1))
        );
        assert_eq!(at.clone().viewed_as(ValueDataType::Decimal), Some(at));
        // Conforming one to `decimal:`, as a rule or query constant does,
        // leaves it as it is rather than failing.
        assert_eq!(past.clone().conform(ValueDataType::Decimal), past);
        // Its order-preserving encoding, as a key or a composite holds it,
        // decodes too.
        let encoded = crate::encode_value_owned(&past);
        assert_eq!(
            crate::decode_value(ValueDataType::Decimal, &encoded).map(|(value, _)| value),
            Some(past.clone())
        );
    }

    #[dialog_common::test]
    fn decimal_keys_and_wire_values_keep_every_digit() {
        let decimal = |text: &str| Value::Decimal(text.parse().unwrap());
        for text in [
            "0.1",
            "4.369",
            "-4.369",
            "100000000000000000000.000000000000000000001",
            "1e-400",
        ] {
            let value = decimal(text);
            assert_eq!(round_trip(&value), value);
            assert_eq!(
                serde_json::from_value::<Value>(serde_json::to_value(&value).unwrap()).unwrap(),
                value
            );
            let bytes = crate::encode_key_value_owned(&value, NUMBER_BAND);
            let (decoded, rest) = crate::decode_value(ValueDataType::Number, &bytes).unwrap();
            assert!(rest.is_empty());
            assert!(decoded.same_number(&value), "{text} decoded to {decoded:?}");
            assert_eq!(value.identity_key(), decoded.identity_key());
        }
        assert_eq!(
            decimal("0.30").identity_key(),
            Value::Float(0.3).identity_key()
        );
        assert_eq!(
            decimal("3.0").identity_key(),
            Value::UnsignedInt(3).identity_key()
        );
        let cents = ValueDataType::DecimalPlaces(2);
        assert_eq!(decimal("-4.369").viewed_as(cents), Some(decimal("-4.37")));
        assert_eq!(decimal("4.369").viewed_as(cents), Some(decimal("4.36")));
        assert_eq!(Value::Float(f64::INFINITY).viewed_as(cents), None);
        for invalid in ["decimal:-1", "decimal:02", "decimal:4294967296"] {
            assert_eq!(ValueDataType::named(invalid), None);
        }
    }

    fn cbor(value: &Value) -> Vec<u8> {
        serde_ipld_dagcbor::to_vec(value).expect("encodes")
    }

    fn round_trip(value: &Value) -> Value {
        serde_ipld_dagcbor::from_slice(&cbor(value)).expect("decodes")
    }

    /// Text that is a valid URI comes back as text, not as an entity.
    #[dialog_common::test]
    fn it_round_trips_text_shaped_like_a_uri() {
        let text = Value::String("https://example.com".into());
        assert_eq!(round_trip(&text), text);
        let bare = Value::String("foo:".into());
        assert_eq!(round_trip(&bare), bare);
    }

    /// A symbol comes back as a symbol, not as text.
    #[dialog_common::test]
    fn it_round_trips_a_symbol() {
        let symbol = Value::Symbol("person/name".parse().expect("a relation"));
        assert_eq!(round_trip(&symbol), symbol);
    }

    /// An integer comes back as the integer it was, and a record as a
    /// record.
    #[dialog_common::test]
    fn it_round_trips_integers_and_a_record() {
        let unsigned = Value::UnsignedInt(5);
        assert_eq!(round_trip(&unsigned), unsigned);
        let signed = Value::SignedInt(5);
        assert_eq!(round_trip(&signed), signed);
        let record = Value::Record(vec![1, 2, 3]);
        assert_eq!(round_trip(&record), record);
    }

    /// A value conforms to a type that reads its spelling or number, and
    /// stays as it is otherwise.
    #[dialog_common::test]
    fn it_conforms_a_value_to_a_type_that_reads_it() {
        let entity = |uri: &str| Value::Entity(uri.parse().expect("an entity"));
        assert_eq!(
            entity("case:active").conform(ValueDataType::String),
            Value::String("case:active".into())
        );
        assert_eq!(
            Value::String("case:active".into()).conform(ValueDataType::Entity),
            entity("case:active")
        );
        assert_eq!(
            Value::String("person/name".into()).conform(ValueDataType::Symbol),
            Value::Symbol("person/name".parse().expect("a relation"))
        );
        assert_eq!(
            Value::UnsignedInt(5).conform(ValueDataType::SignedInt),
            Value::SignedInt(5)
        );
        assert_eq!(
            Value::SignedInt(-5).conform(ValueDataType::UnsignedInt),
            Value::SignedInt(-5),
            "a negative integer is no natural number"
        );
        assert_eq!(
            Value::String("not an entity".into()).conform(ValueDataType::Entity),
            Value::String("not an entity".into())
        );
        assert_eq!(
            Value::Boolean(true).conform(ValueDataType::String),
            Value::Boolean(true)
        );
    }

    /// Every value survives a round trip through JSON, written bare where
    /// its bare payload reads back as itself and tagged where it does not.
    #[dialog_common::test]
    fn it_round_trips_every_value_through_json() {
        let cases = [
            (Value::String("Alice".into()), serde_json::json!("Alice")),
            (
                Value::String("https://example.com".into()),
                serde_json::json!({ "text:": "https://example.com" }),
            ),
            (
                Value::Entity("did:web:cdata.earth".parse().expect("an entity")),
                serde_json::json!("did:web:cdata.earth"),
            ),
            (
                Value::Symbol("person/name".parse().expect("a relation")),
                serde_json::json!({ "symbol:": "person/name" }),
            ),
            (Value::UnsignedInt(5), serde_json::json!(5)),
            (Value::SignedInt(-5), serde_json::json!(-5)),
            (Value::SignedInt(5), serde_json::json!({ "integer:": 5 })),
            (Value::Float(5.5), serde_json::json!(5.5)),
            (Value::Boolean(true), serde_json::json!(true)),
            (Value::Bytes(vec![1, 2]), serde_json::json!([1, 2])),
            (
                Value::Record(vec![1, 2]),
                serde_json::json!({ "record:": [1, 2] }),
            ),
        ];
        for (value, json) in cases {
            assert_eq!(
                serde_json::to_value(&value).expect("encodes"),
                json,
                "{value:?}"
            );
            let decoded: Value = serde_json::from_value(json).expect("decodes");
            assert_eq!(decoded, value);
        }
    }

    /// A value written bare in binary by an earlier release reads as the
    /// first type its payload fits, as it always did.
    #[dialog_common::test]
    fn it_reads_the_bare_payloads_earlier_releases_wrote() {
        let bare = |value: &Value| serde_ipld_dagcbor::to_vec(&value.untagged()).expect("encodes");
        let read =
            |bytes: Vec<u8>| -> Value { serde_ipld_dagcbor::from_slice(&bytes).expect("decodes") };
        assert_eq!(
            read(bare(&Value::String("Alice".into()))),
            Value::String("Alice".into())
        );
        assert_eq!(
            read(bare(&Value::String("did:web:cdata.earth".into()))),
            Value::Entity("did:web:cdata.earth".parse().expect("an entity"))
        );
        assert_eq!(read(bare(&Value::UnsignedInt(5))), Value::UnsignedInt(5));
        assert_eq!(read(bare(&Value::SignedInt(-5))), Value::SignedInt(-5));
        assert_eq!(
            read(bare(&Value::Bytes(vec![1, 2]))),
            Value::Bytes(vec![1, 2])
        );
    }

    /// Values of different types encode to different bytes, so a hash
    /// over the encoding tells them apart.
    #[dialog_common::test]
    fn it_encodes_values_of_different_types_differently() {
        let pairs = [
            (
                Value::String("foo:".into()),
                Value::Entity("foo:".parse().expect("an entity")),
            ),
            (
                Value::String("person/name".into()),
                Value::Symbol("person/name".parse().expect("a relation")),
            ),
            (Value::UnsignedInt(5), Value::SignedInt(5)),
            (Value::Bytes(vec![1]), Value::Record(vec![1])),
        ];
        for (left, right) in pairs {
            assert_ne!(cbor(&left), cbor(&right), "{left:?} and {right:?}");
        }
    }
}

/// The sized number types read numbers by range and precision: they filter
/// what is out of range, coerce only where they lose precision, and hold
/// exactly the numbers they read unchanged.
#[cfg(test)]
mod number_tests;

#[cfg(test)]
mod view_tests {
    #![allow(unexpected_cfgs)]

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    #[dialog_common::test]
    fn it_reads_numbers_through_rust_numeric_views() {
        use ValueDataType::*;
        let cases: [(Value, ValueDataType, Option<Value>); 16] = [
            (Value::SignedInt(255), U8, Some(Value::UnsignedInt(255))),
            (Value::UnsignedInt(256), U8, None),
            (Value::SignedInt(-1), U8, None),
            (Value::Float(2.7), U8, Some(Value::UnsignedInt(2))),
            (Value::Float(-2.5), I8, Some(Value::SignedInt(-3))),
            (Value::SignedInt(-129), I8, None),
            (Value::SignedInt(-128), I8, Some(Value::SignedInt(-128))),
            (Value::UnsignedInt(1 << 40), U32, None),
            (
                Value::UnsignedInt(u128::MAX),
                U128,
                Some(Value::UnsignedInt(u128::MAX)),
            ),
            (Value::UnsignedInt(1 << 63), I64, None),
            (
                Value::Float(0.1),
                F32,
                Some(Value::Float(f64::from(0.1f32))),
            ),
            (Value::Float(1e40), F32, None),
            (
                Value::Float(f64::INFINITY),
                F32,
                Some(Value::Float(f64::INFINITY)),
            ),
            (Value::UnsignedInt(3), F64, Some(Value::Float(3.0))),
            (Value::Float(0.1), F64, Some(Value::Float(0.1))),
            (
                Value::String("3".into()),
                U8,
                Some(Value::String("3".into())),
            ),
        ];
        for (value, view, expected) in cases {
            assert_eq!(
                value.clone().viewed_as(view),
                expected,
                "{value:?} as {view}"
            );
        }
    }

    /// Every replica must read a number through a view to the same bytes,
    /// so the edge cases are pinned as exact bits rather than compared with
    /// what this target computes: the test runs on wasm32 as well as
    /// natively, and both must produce these constants.
    #[dialog_common::test]
    fn it_views_identically_on_every_target() {
        use ValueDataType::{F32, F64, I8, I64, SignedInt, U8, U64};
        fn bits(value: &Option<Value>) -> String {
            match value {
                Some(Value::Float(float)) => format!("f{:016x}", float.to_bits()),
                Some(Value::UnsignedInt(natural)) => format!("u{natural}"),
                Some(Value::SignedInt(integer)) => format!("i{integer}"),
                Some(other) => format!("{other:?}"),
                None => "none".into(),
            }
        }
        let quiet_nan = f64::from_bits(0x7ff8_0000_0000_0001);
        let cases: [(Value, ValueDataType, &str); 25] = [
            (Value::Float(255.0), U8, "u255"),
            (Value::Float(255.999), U8, "u255"),
            (Value::Float(256.0), U8, "none"),
            (Value::Float(-0.0), U8, "u0"),
            (Value::Float(-0.5), U8, "none"),
            (Value::Float(f64::NAN), U8, "none"),
            (Value::Float(f64::INFINITY), U8, "none"),
            (Value::Float(-128.0), I8, "i-128"),
            (Value::Float(-128.5), I8, "none"),
            (Value::Float(127.999), I8, "i127"),
            (Value::Float(128.0), I8, "none"),
            (Value::SignedInt(-129), I8, "none"),
            (
                Value::UnsignedInt(u64::MAX as u128),
                U64,
                "u18446744073709551615",
            ),
            (Value::Float(18_446_744_073_709_551_616.0), U64, "none"),
            // A float is the decimal it prints as: `-2^63` as a float is
            // -9223372036854776000, below `i64::MIN`, so `integer:64` does
            // not see it, and `integer:` reads it as that decimal.
            (Value::Float(-9_223_372_036_854_775_808.0), I64, "none"),
            (
                Value::Float(-9_223_372_036_854_775_808.0),
                SignedInt,
                "i-9223372036854776000",
            ),
            (Value::Float(1e-45), F32, "f36a0000000000000"),
            (Value::Float(f64::from(f32::MAX)), F32, "f47efffffe0000000"),
            (Value::Float(3.402_823_7e38), F32, "none"),
            (Value::Float(0.1), F32, "f3fb99999a0000000"),
            (Value::Float(-0.0), F32, "f8000000000000000"),
            (Value::Float(quiet_nan), F32, "f7ff8000000000000"),
            (Value::Float(f64::NEG_INFINITY), F32, "ffff0000000000000"),
            (Value::UnsignedInt(16_777_217), F32, "f4170000000000000"),
            (Value::SignedInt(-3), F64, "fc008000000000000"),
        ];
        for (value, view, expected) in cases {
            assert_eq!(
                bits(&value.clone().viewed_as(view)),
                expected,
                "{value:?} as {view}"
            );
        }
    }

    /// A name is read as a search for it among the names of every type
    /// reads it: each name every type is written by, and every near miss
    /// of one (another case, a prefix, a suffix, a character more).
    #[dialog_common::test]
    fn it_reads_a_name_as_a_search_of_every_type_does() {
        let search = |name: &str| {
            ValueDataType::ALL
                .into_iter()
                .find(|kind| kind.uri() == name || kind.legacy_name() == name)
        };
        for kind in ValueDataType::ALL {
            for name in [kind.uri(), kind.legacy_name()] {
                assert_eq!(ValueDataType::named(&name), Some(kind), "{name}");
                let mut near = vec![
                    name.to_lowercase(),
                    name.to_uppercase(),
                    format!("{name}:"),
                    format!("{name} "),
                    format!(" {name}"),
                    format!("{name}x"),
                ];
                near.extend((0..name.len()).map(|at| name[..at].to_string()));
                near.extend((1..=name.len()).map(|at| name[at..].to_string()));
                for near in near {
                    assert_eq!(ValueDataType::named(&near), search(&near), "{near:?}");
                }
            }
        }
        let scaled = ValueDataType::DecimalPlaces(2);
        assert_eq!(ValueDataType::named(&scaled.uri()), Some(scaled));
        assert_eq!(ValueDataType::named(""), None);
    }

    /// A sized number type is named by its kind and width, under the
    /// entity of the unbounded kind it narrows: `natural:8` narrows
    /// `natural:`. The Rust spellings name no type.
    #[dialog_common::test]
    fn it_names_sized_number_types_by_kind_and_width() {
        use ValueDataType::{F32, F64, I8, I128, U8, U64};
        for (view, name) in [
            (U8, "natural:8"),
            (U64, "natural:64"),
            (I8, "integer:8"),
            (I128, "integer:128"),
            (F32, "float:32"),
            (F64, "float:64"),
        ] {
            assert_eq!(view.uri(), name);
            assert_eq!(ValueDataType::named(name), Some(view));
            assert_eq!(view.to_string(), name);
        }
        for rust in ["u8:", "i32:", "f64:", "U8"] {
            assert_eq!(ValueDataType::named(rust), None, "{rust} names no type");
        }
        // The unbounded kinds stay their own types.
        assert_ne!(
            ValueDataType::named("natural:"),
            ValueDataType::named("natural:128")
        );
    }

    #[dialog_common::test]
    fn it_writes_only_what_a_view_holds_exactly() {
        use ValueDataType::*;
        assert!(U8.holds(&Value::UnsignedInt(255)));
        assert!(
            U8.holds(&Value::SignedInt(7)),
            "an integer 7 is the natural 7"
        );
        assert!(!U8.holds(&Value::UnsignedInt(256)));
        assert!(!U8.holds(&Value::Float(2.5)));
        assert!(U8.holds(&Value::Float(3.0)), "3.0 is the number 3");
        assert!(I8.holds(&Value::SignedInt(-128)));
        assert!(!I8.holds(&Value::SignedInt(128)));
        assert!(F32.holds(&Value::Float(f64::from(0.1f32))));
        assert!(!F32.holds(&Value::Float(0.1)), "0.1 is not an f32");
        assert!(F64.holds(&Value::Float(0.1)));
        assert!(!U8.holds(&Value::String("3".into())));
    }

    #[dialog_common::test]
    fn it_compares_numbers_by_value() {
        assert!(Value::UnsignedInt(5).same_number(&Value::SignedInt(5)));
        assert!(Value::SignedInt(5).same_number(&Value::Float(5.0)));
        assert!(!Value::SignedInt(-5).same_number(&Value::UnsignedInt(5)));
        assert!(!Value::Float(5.5).same_number(&Value::SignedInt(5)));
        // The nearest float to 2^60 + 1 is 2^60, not the same number.
        assert!(!Value::UnsignedInt((1 << 60) + 1).same_number(&Value::Float(2f64.powi(60))));
        // A float is the decimal it prints as, the identity the band keys
        // it by: 2^60 as a float prints as 1152921504606847000, so it is
        // that natural and not 2^60.
        assert!(!Value::UnsignedInt(1 << 60).same_number(&Value::Float(2f64.powi(60))));
        assert!(
            Value::UnsignedInt(1_152_921_504_606_847_000).same_number(&Value::Float(2f64.powi(60)))
        );
        assert!(Value::UnsignedInt(10u128.pow(30)).same_number(&Value::Float(1e30)));
    }

    #[dialog_common::test]
    fn it_nests_views_by_range_and_precision() {
        use ValueDataType::*;
        for (inner, outer) in [
            (U8, U16),
            (U8, I16),
            (U16, F32),
            (U32, F64),
            (I32, I64),
            (F32, F64),
            (U64, U128),
            (U64, I128),
        ] {
            assert!(inner.nests_in(outer), "{inner} in {outer}");
            assert!(
                inner == outer || !outer.nests_in(inner),
                "{outer} not in {inner}"
            );
        }
        for (a, b) in [(U8, I8), (I8, U16), (U32, F32), (U64, F64), (F64, U64)] {
            assert!(!a.nests_in(b), "{a} not in {b}");
        }
    }
}

#[cfg(test)]
mod size_tests {
    #![allow(unexpected_cfgs)]

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use std::borrow::Cow;
    use std::mem::{align_of, size_of};

    use super::*;
    use crate::ValueView;

    /// A tag beside the largest scalar payload, the size `Value` and
    /// `ValueView` had before composites: 32 bytes on a 64-bit target.
    fn scalar_size(payload: usize) -> usize {
        (payload.max(size_of::<u128>()) + 1).next_multiple_of(align_of::<u128>())
    }

    /// A composite costs no value that is not one: `Value`, `ValueView`
    /// and an absent `Value` stay the size their scalars give them (32
    /// bytes on a 64-bit target), and a `Composite` is no larger than the
    /// `Vec` a `Value::Bytes` holds. Every row a scan, a commit or a query
    /// moves holds these, so a larger composite would cost every one.
    #[dialog_common::test]
    fn it_keeps_values_the_size_their_scalars_give_them() {
        assert!(size_of::<Composite>() <= size_of::<Vec<u8>>());
        assert_eq!(size_of::<Value>(), scalar_size(size_of::<Vec<u8>>()));
        assert_eq!(size_of::<Option<Value>>(), size_of::<Value>());
        assert_eq!(
            size_of::<ValueView<'static>>(),
            scalar_size(size_of::<Cow<'static, [u8]>>())
        );
        #[cfg(target_pointer_width = "64")]
        {
            assert_eq!(size_of::<Value>(), 32);
            assert_eq!(size_of::<ValueView<'static>>(), 32);
        }
    }
}
