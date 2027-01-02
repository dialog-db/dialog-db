//! Bytes as text in base58 (the bitcoin alphabet), of any length.
//!
//! The `base58` crate reads at most 132 bytes and refuses the rest, and its
//! work grows with the square of the length: a value of 1 MB takes it a
//! quarter of an hour to write. This reads and writes the same text, in about
//! a second for that value.

use num_bigint::BigUint;

use crate::DialogCorpusError;

const ALPHABET: &[u8; 58] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

/// How many digits are read by one multiplication after another. More are
/// split in two halves, each read by itself.
const SHORT: usize = 1024;

/// `bytes` as base58.
pub fn encode(bytes: &[u8]) -> String {
    let zeros = bytes.iter().take_while(|byte| **byte == 0).count();
    let mut text = "1".repeat(zeros);
    if zeros < bytes.len() {
        let digits = BigUint::from_bytes_be(&bytes[zeros..]).to_radix_be(58);
        text.extend(
            digits
                .iter()
                .map(|digit| char::from(ALPHABET[usize::from(*digit)])),
        );
    }
    text
}

/// The bytes that `text` is the base58 of, or
/// [`InvalidValue`](DialogCorpusError::InvalidValue) naming the first
/// character that is no digit of it.
pub fn decode(text: &str) -> Result<Vec<u8>, DialogCorpusError> {
    let digits = text
        .char_indices()
        .map(|(at, character)| {
            let digit = ALPHABET
                .iter()
                .zip(0u8..)
                .find(|(symbol, _)| char::from(**symbol) == character);
            digit.map(|(_, digit)| digit).ok_or_else(|| {
                DialogCorpusError::InvalidValue(format!("not base58: {character:?} at {at}"))
            })
        })
        .collect::<Result<Vec<u8>, _>>()?;
    let zeros = digits.iter().take_while(|digit| **digit == 0).count();
    let mut bytes = vec![0; zeros];
    if zeros < digits.len() {
        let digits = &digits[zeros..];
        // 58 to the power of `SHORT`, of twice that, and so on, up to the
        // half that the digits are first split by.
        let mut powers = Vec::new();
        let mut half = SHORT;
        while half < digits.len() {
            let next = match powers.last() {
                None => BigUint::from(58u8).pow(SHORT as u32),
                Some(last) => last * last,
            };
            powers.push(next);
            half *= 2;
        }
        bytes.extend(number(digits, &powers).to_bytes_be());
    }
    Ok(bytes)
}

/// The number that `digits` write, the greatest first. `powers` are of
/// `SHORT` digits, twice that, and so on.
fn number(digits: &[u8], powers: &[BigUint]) -> BigUint {
    let Some((power, powers)) = powers.split_last() else {
        return digits.chunks(9).fold(BigUint::default(), |number, chunk| {
            let read = |value: u64, digit: &u8| value * 58 + u64::from(*digit);
            number * 58u64.pow(chunk.len() as u32) + chunk.iter().fold(0, read)
        });
    };
    let low = SHORT << powers.len();
    if digits.len() <= low {
        return number(digits, powers);
    }
    let (high, low) = digits.split_at(digits.len() - low);
    number(high, powers) * power + number(low, powers)
}

#[cfg(test)]
mod tests {
    use base58::{FromBase58, ToBase58};
    use rand::{Rng, SeedableRng, rngs::StdRng};

    use super::*;

    #[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_service_worker);

    /// Up to the length the crate reads, both write the same text and read it
    /// back alike, zeros at the start included.
    #[dialog_common::test]
    fn it_writes_and_reads_what_the_crate_does() {
        let mut random = StdRng::seed_from_u64(58);
        for length in 0..=128 {
            for zeros in [0, 1, length / 2, length] {
                let mut bytes: Vec<u8> = (0..length).map(|_| random.r#gen()).collect();
                bytes[..zeros.min(length)].fill(0);
                let text = encode(&bytes);
                assert_eq!(text, bytes.to_base58());
                assert_eq!(text.from_base58().unwrap(), bytes);
                assert_eq!(decode(&text).unwrap(), bytes);
            }
        }
    }

    /// A value the crate refuses to read is read, up to a megabyte, and so is
    /// one that splits unevenly or just at a half.
    #[dialog_common::test]
    fn it_reads_back_bytes_of_any_length() {
        let mut random = StdRng::seed_from_u64(132);
        let mut lengths = vec![132, 133, 1_000, 10_000, 1 << 20];
        lengths.extend(740..760);
        lengths.extend(1_490..1_510);
        for length in lengths {
            let bytes: Vec<u8> = (0..length).map(|_| random.r#gen()).collect();
            assert_eq!(decode(&encode(&bytes)).unwrap(), bytes, "{length} bytes");
        }
    }

    /// Zeros keep their place where the digits are split: whole halves of
    /// them, and those a half begins with.
    #[dialog_common::test]
    fn it_keeps_the_zeros_of_a_long_value() {
        let mut bytes = vec![0; 5_000];
        bytes[7] = 1;
        bytes[4_990] = 9;
        let text = encode(&bytes);
        assert_eq!(text.chars().take_while(|digit| *digit == '1').count(), 7);
        assert_eq!(decode(&text).unwrap(), bytes);
        for text in [
            format!("2{}", "1".repeat(5_000)),
            format!("2{}z{}", "1".repeat(3_000), "1".repeat(1_100)),
        ] {
            assert_eq!(encode(&decode(&text).unwrap()), text);
        }
    }

    #[dialog_common::test]
    fn it_names_a_character_that_is_no_digit() {
        for (text, said) in [
            ("4vJ0", "not base58: '0' at 3"),
            ("é", "not base58: 'é' at 0"),
        ] {
            assert!(
                matches!(decode(text), Err(DialogCorpusError::InvalidValue(reason)) if reason == said),
                "{text}"
            );
        }
    }
}
