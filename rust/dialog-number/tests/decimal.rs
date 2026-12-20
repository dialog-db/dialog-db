//! Decimal arithmetic must return the same canonical numbers as direct input.
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_number::{DecimalError, MAX_DECIMAL_PLACES, Number, Rounding};

fn decimal(text: &str) -> Number {
    text.parse().expect("finite decimal")
}

#[dialog_common::test]
fn it_preserves_decimal_identity() {
    for (input, expected, places) in [
        ("-0.000", "0", 0),
        ("+003.000", "3", 0),
        ("-1.2300E+3", "-1230", 0),
        (".0000123", "123e-7", 7),
        ("10.000000000000000001", "10000000000000000001e-18", 18),
    ] {
        let n = decimal(input);
        assert_eq!(n, decimal(expected));
        assert_eq!(n.decimal_scale(), Some(places));
        assert_eq!(Number::decode(&n.to_bytes()), Ok(n.clone()));
        assert_eq!(decimal(&n.to_string()), n);
    }
    assert_eq!(decimal("0.1"), Number::from(0.1));
    assert_ne!(decimal("0.10000000000000001"), Number::from(0.1));
    assert_eq!(decimal(&u128::MAX.to_string()), Number::from(u128::MAX));
    for invalid in [
        "", ".", "+", "1.2.3", "1e", "NaN", "inf", "1e2e3", " 0", "--1",
    ] {
        assert_eq!(invalid.parse::<Number>(), Err(DecimalError::Syntax));
    }
}

#[dialog_common::test]
fn it_keeps_exact_intermediates() {
    let tenth = decimal("0.1");
    let sum = tenth.decimal_add(&decimal("0.2")).unwrap();
    assert_eq!(sum.to_bytes(), decimal("0.3").to_bytes());
    let large = decimal("1e34");
    assert_eq!(
        large.decimal_add(&tenth).unwrap().decimal_subtract(&large),
        Ok(tenth)
    );
    assert_eq!(
        decimal("-0.25").decimal_multiply(&decimal(".25")),
        Ok(decimal("-0.0625"))
    );
    assert_eq!(large.decimal_subtract(&large), Ok(Number::ZERO));
}

#[dialog_common::test]
fn it_reduces_before_testing_for_repetition() {
    for (a, b, expected) in [
        ("0", "-3", "0"),
        ("3", "6", "0.5"),
        ("-1", "-8", ".125"),
        ("1", "-40", "-.025"),
        ("2.4", ".03", "80"),
        ("0.3", "1.5", ".2"),
    ] {
        assert_eq!(
            decimal(a).decimal_divide(&decimal(b)),
            Ok(decimal(expected))
        );
    }
    assert_eq!(
        decimal("1").decimal_divide(&decimal("3")),
        Err(DecimalError::Repeating)
    );
}

#[dialog_common::test]
fn it_rounds_the_ratio_once() {
    for (a, b, floor, truncate, nearest) in [
        ("1", "3", ".33", ".33", ".33"),
        ("2", "3", ".66", ".66", ".67"),
        ("-1", "3", "-.34", "-.33", "-.33"),
        ("1", "-8", "-.13", "-.12", "-.13"),
        ("-1", "-8", ".12", ".12", ".13"),
        ("1", "4", ".25", ".25", ".25"),
        ("-0.0001", "1", "-.01", "0", "0"),
        ("1.24499", "1", "1.24", "1.24", "1.24"),
    ] {
        for (mode, expected) in [
            (Rounding::Floor, floor),
            (Rounding::Truncate, truncate),
            (Rounding::Nearest, nearest),
        ] {
            assert_eq!(
                decimal(a).decimal_divide_rounded(&decimal(b), 2, mode),
                Ok(decimal(expected))
            );
        }
    }
    let stored = decimal("-4.369");
    let read = stored.decimal_round(2, Rounding::Floor).unwrap();
    assert_eq!(read, decimal("-4.37"));
    assert_eq!(read.decimal_round(2, Rounding::Floor), Ok(read));
}

/// A number with up to `MAX_DECIMAL_PLACES` places rounds exactly in
/// every mode. One with more is refused whatever the target places, even
/// places that would hold it, so every view omits the same numbers.
#[dialog_common::test]
fn it_rounds_up_to_the_place_limit_and_refuses_past_it() {
    let limit = usize::try_from(MAX_DECIMAL_PLACES).unwrap();
    let long = |sign: &str, digits: &str, fill: &str, places: usize| {
        let fill = fill.repeat(places - digits.len() - 1);
        decimal(&format!("{sign}0.{digits}{fill}1"))
    };
    for (value, places, floor, truncate, nearest) in [
        (long("", "333", "0", limit), 2, "0.33", "0.33", "0.33"),
        (long("-", "333", "0", limit), 2, "-0.34", "-0.33", "-0.33"),
        (long("", "125", "0", limit), 2, "0.12", "0.12", "0.13"),
        (long("-", "125", "0", limit), 2, "-0.13", "-0.12", "-0.13"),
        (long("", "124", "9", limit), 2, "0.12", "0.12", "0.12"),
        (
            long("-", "1249", "0", limit),
            3,
            "-0.125",
            "-0.124",
            "-0.125",
        ),
        (long("-", "5", "0", limit), 0, "-1", "0", "-1"),
        (long("-", "000", "7", limit), 2, "-0.01", "0", "0"),
    ] {
        assert_eq!(value.decimal_scale(), Some(MAX_DECIMAL_PLACES));
        for (mode, expected) in [
            (Rounding::Floor, floor),
            (Rounding::Truncate, truncate),
            (Rounding::Nearest, nearest),
        ] {
            assert_eq!(
                value.decimal_round(places, mode),
                Ok(decimal(expected)),
                "{mode:?} to {places}"
            );
        }
    }
    let within = long("-", "333", "0", limit);
    assert!(!within.exceeds_decimal_places());
    let past = long("-", "333", "0", limit + 1);
    assert!(past.exceeds_decimal_places());
    for places in [0, 2, u32::MAX] {
        for mode in [Rounding::Floor, Rounding::Truncate, Rounding::Nearest] {
            assert_eq!(past.decimal_round(places, mode), Err(DecimalError::Limit));
        }
    }
    // Arithmetic is exact past the limit. A read omits the result, and a
    // formula that rounds it rounds it exactly.
    let product = within.decimal_multiply(&within).expect("an exact product");
    assert!(product.exceeds_decimal_places());
    assert_eq!(
        product.decimal_round(2, Rounding::Floor),
        Err(DecimalError::Limit)
    );
    for mode in [Rounding::Floor, Rounding::Truncate, Rounding::Nearest] {
        assert_eq!(product.decimal_round_result(2, mode), Ok(decimal("0.11")));
    }
    assert_eq!(
        past.decimal_round_result(2, Rounding::Floor),
        Ok(decimal("-0.34"))
    );
}

#[dialog_common::test]
fn it_reports_undefined_results_and_limits() {
    let one = decimal("1");
    assert_eq!(
        one.decimal_divide(&Number::ZERO),
        Err(DecimalError::DivisionByZero)
    );
    assert_eq!(
        one.decimal_divide_rounded(&Number::ZERO, 2, Rounding::Nearest),
        Err(DecimalError::DivisionByZero)
    );
    assert_eq!(
        one.decimal_add(&Number::INFINITY),
        Err(DecimalError::NonFinite)
    );
    assert_eq!(Number::NAN.decimal_scale(), None);
    assert_eq!("1e135646".parse::<Number>(), Err(DecimalError::Limit));
    assert_eq!(
        decimal("1e135645").decimal_multiply(&decimal("10")),
        Err(DecimalError::Limit)
    );
    assert_eq!(
        one.decimal_divide_rounded(&decimal("3"), u32::MAX, Rounding::Floor),
        Err(DecimalError::Limit)
    );
}

#[dialog_common::test]
fn it_matches_integer_arithmetic_on_a_grid_of_signed_ratios() {
    // Independent oracle in thousandths, including negative divisors,
    // half steps, exact results and carries through the decimal point.
    for a in -20i128..=20 {
        for b in (-20i128..=20).filter(|b| *b != 0) {
            let numerator = Number::from(a);
            let denominator = Number::from(b);
            let scaled = a * 1000 * b.signum();
            let unit = b.abs();
            let trunc = scaled / unit;
            let nearest = trunc
                + if (scaled % unit).abs() * 2 >= unit {
                    scaled.signum()
                } else {
                    0
                };
            for (mode, expected) in [
                (Rounding::Floor, scaled.div_euclid(unit)),
                (Rounding::Nearest, nearest),
                (Rounding::Truncate, trunc),
            ] {
                let result = numerator
                    .decimal_divide_rounded(&denominator, 3, mode)
                    .unwrap();
                assert_eq!(
                    result,
                    decimal(&format!("{expected}e-3")),
                    "{a}/{b} {mode:?}"
                );
            }
            match numerator.decimal_divide(&denominator) {
                Ok(exact) => assert_eq!(exact.decimal_multiply(&denominator), Ok(numerator)),
                Err(DecimalError::Repeating) => assert_ne!((a * 10i128.pow(5)) % b, 0),
                Err(error) => panic!("unexpected error for {a}/{b}: {error}"),
            }
        }
    }
}

#[dialog_common::test]
fn exact_scalar_reads_never_change_the_numeric_key() {
    use dialog_number::{Scalar, read_exact_scalar};
    for text in [
        "0",
        "-42",
        "0.1",
        "-0.125",
        "1.7976931348623157e308",
        "5e-324",
        "0.10000000000000001",
        "-1.000000000000000000000001",
        "1e-400",
        "1e400",
    ] {
        let value = decimal(text);
        let mut bytes = value.to_bytes();
        bytes.push(0);
        let (scalar, read) = read_exact_scalar(&bytes).unwrap();
        assert_eq!(read, bytes.len() - 1);
        match scalar {
            Some(Scalar::Integer(n)) => assert_eq!(value, Number::from(n)),
            Some(Scalar::Natural(n)) => assert_eq!(value, Number::from(n)),
            Some(Scalar::Float(n)) => assert_eq!(value, Number::from(n)),
            None => assert_ne!(value, Number::from(value.to_f64())),
        }
    }
}

#[dialog_common::test]
fn short_decimal_keys_round_trip_across_the_fast_path_boundaries() {
    use dialog_number::{Scalar, read_exact_scalar};
    for coefficient in [
        "1",
        "-99",
        "12345678901234",
        "-99999999999999",
        "100000000000001",
        "9007199254740993",
    ] {
        for exponent in [
            -324, -305, -304, -302, -301, -300, -23, -2, 0, 2, 17, 18, 19, 285, 298, 300, 301, 308,
        ] {
            let n = decimal(&format!("{coefficient}e{exponent}"));
            let bytes = n.to_bytes();
            let (scalar, read) = read_exact_scalar(&bytes).unwrap();
            assert_eq!(read, bytes.len());
            let decoded = match scalar {
                Some(Scalar::Integer(i)) => Number::from(i),
                Some(Scalar::Natural(i)) => Number::from(i),
                Some(Scalar::Float(f)) => Number::from(f),
                None => {
                    assert_ne!(n, Number::from(n.to_f64()), "{n}");
                    continue;
                }
            };
            assert_eq!(decoded, n);
        }
    }
}
