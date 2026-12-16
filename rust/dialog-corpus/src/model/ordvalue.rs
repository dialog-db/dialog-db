//! Order-preserving encoding of a [`Value`] for placement inside a key.
//!
//! This is what makes value range queries work: a value encoded here sorts, by
//! raw byte comparison, in its semantic order *within its type band* (the value
//! type byte precedes the encoded value in the VAE key, so different types
//! occupy disjoint, contiguous bands and never interleave).
//!
//! Small values are encoded inline and are range-queryable. A value whose
//! encoded form would exceed the tree's inline threshold is spilled: the key
//! carries the value's 32-byte reference instead, which is equality-only. This
//! module produces the encoded value bytes and reports whether they fit inline;
//! the spill decision (threshold and reference substitution) is applied by the
//! caller that knows the tree's manifest.

use crate::{
    NUMBER_BAND, Value, ValueDataType,
    model::ordkey::{
        decode_bool, decode_bytes, decode_f64, decode_i128, decode_u128, encode_bool, encode_bytes,
        encode_f64, encode_i128, encode_u128,
    },
};

/// Encodes a [`Value`] into its order-preserving byte form (without the value
/// type byte, which the key carries separately). Byte order equals semantic
/// order for values of the same type.
pub fn encode_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::UnsignedInt(number) => encode_u128(*number, out),
        Value::SignedInt(number) => encode_i128(*number, out),
        Value::Float(number) => encode_f64(*number, out),
        Value::Decimal(number) => number.encode(out),
        Value::Boolean(boolean) => encode_bool(*boolean, out),
        Value::String(string) => encode_bytes(string.as_bytes(), out),
        Value::Bytes(bytes) => encode_bytes(bytes, out),
        Value::Record(bytes) => encode_bytes(bytes, out),
        Value::Entity(entity) => encode_bytes(entity.as_str().as_bytes(), out),
        Value::Symbol(attribute) => encode_bytes(attribute.to_string().as_bytes(), out),
        // A composite's canonical bytes, escaped as a byte string, so a
        // spilled composite's prefix is delimited as an inline one is.
        Value::Composite(composite) => encode_bytes(&composite.to_bytes(), out),
    }
}

/// Encodes a [`Value`] as a key under a tree's `value_encoding`: in the
/// [`Number`](ValueDataType::Number) band a number is its dialog-number
/// encoding, and everything else is [`encode_value`]'s.
pub fn encode_key_value(value: &Value, value_encoding: u32, out: &mut Vec<u8>) {
    match value {
        Value::UnsignedInt(number) if value_encoding == NUMBER_BAND => {
            dialog_number::encode_u128(*number, out)
        }
        Value::SignedInt(number) if value_encoding == NUMBER_BAND => {
            dialog_number::encode_i128(*number, out)
        }
        Value::Float(number) if value_encoding == NUMBER_BAND => {
            dialog_number::encode_f64(*number, out)
        }
        value => encode_value(value, out),
    }
}

/// [`encode_key_value`], as an owned byte vector.
pub fn encode_key_value_owned(value: &Value, value_encoding: u32) -> Vec<u8> {
    let mut out = Vec::new();
    encode_key_value(value, value_encoding, &mut out);
    out
}

/// The order-preserving encoding of a [`Value`], as an owned byte vector.
pub fn encode_value_owned(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    encode_value(value, &mut out);
    out
}

/// Decodes an order-preserving value of the given type from the front of
/// `bytes`, reconstructing the [`Value`]. Returns the value and the remaining
/// bytes, or `None` on malformed input.
pub fn decode_value(value_type: ValueDataType, bytes: &[u8]) -> Option<(Value, &[u8])> {
    Some(match value_type {
        // The one number band: dialog-number's encoding of any number.
        ValueDataType::Number => return decode_number(bytes),
        ValueDataType::Decimal | ValueDataType::DecimalPlaces(_) => {
            let (number, read) = dialog_number::Number::read(bytes).ok()?;
            let value = Value::decimal(number).ok()?;
            value_type
                .holds(&value)
                .then_some((value, &bytes[read..]))?
        }
        // A sized number type's value is encoded as its storage type.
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
        | ValueDataType::F64) => return decode_value(view.storage(), bytes),
        ValueDataType::UnsignedInt => {
            let (number, rest) = decode_u128(bytes)?;
            (Value::UnsignedInt(number), rest)
        }
        ValueDataType::SignedInt => {
            let (number, rest) = decode_i128(bytes)?;
            (Value::SignedInt(number), rest)
        }
        ValueDataType::Float => {
            let (number, rest) = decode_f64(bytes)?;
            (Value::Float(number), rest)
        }
        ValueDataType::Boolean => {
            let (boolean, rest) = decode_bool(bytes)?;
            (Value::Boolean(boolean), rest)
        }
        ValueDataType::String => {
            let (raw, rest) = decode_bytes(bytes)?;
            (Value::String(String::from_utf8(raw).ok()?), rest)
        }
        ValueDataType::Bytes => {
            let (raw, rest) = decode_bytes(bytes)?;
            (Value::Bytes(raw), rest)
        }
        ValueDataType::Record => {
            let (raw, rest) = decode_bytes(bytes)?;
            (Value::Record(raw), rest)
        }
        ValueDataType::Composite
        | ValueDataType::Map
        | ValueDataType::CompositeRecord
        | ValueDataType::List => {
            let (raw, rest) = decode_bytes(bytes)?;
            (
                Value::Composite(crate::Composite::from_bytes(&raw).ok()?),
                rest,
            )
        }
        ValueDataType::Entity => {
            let (raw, rest) = decode_bytes(bytes)?;
            // As stored: an entity is written in its canonical rendering,
            // so bytes that are not one are not an entity this dialog
            // wrote, and are not read as the entity they would parse to.
            let entity = super::view::stored_entity(&String::from_utf8(raw).ok()?).ok()?;
            (Value::Entity(entity), rest)
        }
        ValueDataType::Symbol => {
            let (raw, rest) = decode_bytes(bytes)?;
            let attribute = String::from_utf8(raw).ok()?.try_into().ok()?;
            (Value::Symbol(attribute), rest)
        }
    })
}

/// Decodes a number in the [`Number`](ValueDataType::Number) band. The band
/// does not record which type wrote a number, so one reads back as the
/// narrowest type that holds it: a whole number as a natural when it is
/// not negative and as an integer when it is, and any other as a float.
/// `3`, `3.0` and the natural `3` are one value in the band, as they are
/// in identity, and a typed read views the value as the type it declares.
fn decode_number(bytes: &[u8]) -> Option<(Value, &[u8])> {
    let (scalar, read) = dialog_number::read_scalar(bytes).ok()?;
    let value = match scalar {
        dialog_number::Scalar::Integer(integer) => match u128::try_from(integer) {
            Ok(natural) => Value::UnsignedInt(natural),
            Err(_) => Value::SignedInt(integer),
        },
        dialog_number::Scalar::Natural(natural) => Value::UnsignedInt(natural),
        dialog_number::Scalar::Float(float) => {
            // Preserve the historical float representation only if it
            // reproduces the exact key. Longer decimals need all digits.
            if dialog_number::Number::from(float).to_bytes() == bytes[..read] {
                Value::Float(float)
            } else {
                Value::decimal(dialog_number::Number::decode(&bytes[..read]).ok()?).ok()?
            }
        }
    };
    Some((value, &bytes[read..]))
}

#[cfg(test)]
mod tests {
    #![allow(unexpected_cfgs)]
    // The dialog_common::test macro requires async test fns; these pure-codec
    // tests await nothing.
    #![allow(clippy::unused_async)]

    use super::*;

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    /// Every value type round-trips encode -> decode unchanged.
    #[dialog_common::test]
    async fn it_round_trips_every_value_type() -> anyhow::Result<()> {
        let values = vec![
            Value::UnsignedInt(42),
            Value::SignedInt(-7),
            Value::Float(3.5),
            Value::Boolean(true),
            Value::String("hello".into()),
            Value::Bytes(vec![1, 2, 3]),
            Value::Record(vec![9, 8, 7]),
        ];
        for value in values {
            let encoded = encode_value_owned(&value);
            let (decoded, rest) = decode_value(value.data_type(), &encoded).expect("decodes");
            assert_eq!(decoded, value, "round-trip {value:?}");
            assert!(rest.is_empty());
        }
        Ok(())
    }

    /// Encoded unsigned integers sort in numeric order, so a VAE range scan
    /// over the encoding returns the right values.
    #[dialog_common::test]
    async fn it_orders_integers_for_range_scans() -> anyhow::Result<()> {
        let mut encodings: Vec<Vec<u8>> = [3u128, 1, 2, 256, 255, 0]
            .iter()
            .map(|&n| encode_value_owned(&Value::UnsignedInt(n)))
            .collect();
        encodings.sort();
        let decoded: Vec<u128> = encodings
            .iter()
            .map(
                |e| match decode_value(ValueDataType::UnsignedInt, e).unwrap().0 {
                    Value::UnsignedInt(n) => n,
                    _ => unreachable!(),
                },
            )
            .collect();
        assert_eq!(decoded, vec![0, 1, 2, 3, 255, 256], "sorted numerically");
        Ok(())
    }

    /// Signed integers sort across the sign boundary.
    #[dialog_common::test]
    async fn it_orders_signed_across_zero() -> anyhow::Result<()> {
        let neg = encode_value_owned(&Value::SignedInt(-1));
        let zero = encode_value_owned(&Value::SignedInt(0));
        let pos = encode_value_owned(&Value::SignedInt(1));
        assert!(neg < zero && zero < pos);
        Ok(())
    }

    /// Strings sort lexically and are prefix-safe (the terminator).
    #[dialog_common::test]
    async fn it_orders_strings_prefix_safely() -> anyhow::Result<()> {
        let car = encode_value_owned(&Value::String("car".into()));
        let carpet = encode_value_owned(&Value::String("carpet".into()));
        assert!(car < carpet);
        Ok(())
    }
}
