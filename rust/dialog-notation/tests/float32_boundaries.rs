//! A comparison of a `float32` read with a number written out, at and
//! near the values where a `float32` rounds, answers as the stored
//! `float32` compared with the number's nearest `float32`, for every
//! comparison.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::cmp::Ordering;

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(claim (:v/f32 float32) :xyz.v/f32)
(claim (:v/f float) :xyz.v/f)
(claim (:v/i integer) :xyz.v/i)
(claim (:v/n natural) :xyz.v/n)"#;

/// `number` written out with a point, `1.0e-46` and not `1e-46`.
fn pointed(number: f64) -> String {
    let written = format!("{number:?}");
    match written.split_once('e') {
        Some((mantissa, exponent)) if !mantissa.contains('.') => format!("{mantissa}.0e{exponent}"),
        _ => written,
    }
}

const OPERATORS: [&str; 6] = ["<", "<=", ">", ">=", "=", "unless="];

/// Whether `ordering`, of a stored value against a number, satisfies
/// `operator`.
fn holds(operator: &str, ordering: Ordering) -> bool {
    match operator {
        "<" => ordering.is_lt(),
        "<=" => ordering.is_le(),
        ">" => ordering.is_gt(),
        ">=" => ordering.is_ge(),
        "=" => ordering.is_eq(),
        "unless=" => ordering.is_ne(),
        _ => unreachable!("{operator}"),
    }
}

/// The subjects `(select (?p <attribute> ?v) (?v <operator> <literal>))`
/// (or `(unless (?v = <literal>))` for `"unless="`) answers, sorted.
async fn answered(
    notebook: &mut Notebook,
    attribute: &str,
    operator: &str,
    literal: &str,
) -> Result<Vec<String>> {
    let clause = match operator {
        "unless=" => format!("(unless (?v = {literal}))"),
        _ => format!("(?v {operator} {literal})"),
    };
    let (rows, _) = match notebook
        .submit(&format!("(select (?p {attribute} ?v) {clause})"))
        .await
    {
        Ok(answered) => answered,
        Err(error) => return Ok(vec![format!("refused: {error:#}")]),
    };
    let mut subjects: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.trim_start_matches('(')
                .split_whitespace()
                .next()
                .map(str::to_string)
        })
        .collect();
    subjects.sort();
    Ok(subjects)
}

/// Every comparison of a `float32` read with a number written out at and
/// near where a `float32` rounds answers as the stored `float32` compared
/// with the number's nearest `float32`.
#[dialog_common::test]
async fn it_compares_a_float32_read_as_its_nearest_float32_at_every_boundary() -> Result<()> {
    let tenth = 0.1f32;
    let above = f32::from_bits(tenth.to_bits() + 1);
    let below = f32::from_bits(tenth.to_bits() - 1);
    let stored: [(&str, f32); 5] = [
        ("x:1", below),
        ("x:2", tenth),
        ("x:3", above),
        ("x:4", 16_777_216.0),
        ("x:5", 0.0),
    ];
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for (subject, value) in stored {
        notebook
            .submit(&format!(
                "(assert ({subject} :v/f32 {:?}))",
                f64::from(value)
            ))
            .await?;
    }
    let midpoint_up = (f64::from(tenth) + f64::from(above)) / 2.0;
    let midpoint_down = (f64::from(tenth) + f64::from(below)) / 2.0;
    let literals: Vec<String> = [
        0.1,
        f64::from(tenth),
        midpoint_up,
        f64::from_bits(midpoint_up.to_bits() - 1),
        f64::from_bits(midpoint_up.to_bits() + 1),
        midpoint_down,
        f64::from_bits(midpoint_down.to_bits() - 1),
        f64::from_bits(midpoint_down.to_bits() + 1),
    ]
    .iter()
    .map(|literal| pointed(*literal))
    .chain(["16777217", "16777215", "16777218", "16777219"].map(String::from))
    .collect();
    let mut wrong = Vec::new();
    for literal in &literals {
        let number: f64 = literal.parse()?;
        let nearest = number as f32;
        for operator in OPERATORS {
            let mut expected: Vec<String> = stored
                .iter()
                .filter(|(_, value)| {
                    let ordering = if nearest.is_finite() {
                        value.partial_cmp(&nearest)
                    } else {
                        f64::from(*value).partial_cmp(&number)
                    };
                    ordering.is_some_and(|ordering| holds(operator, ordering))
                })
                .map(|(subject, _)| subject.to_string())
                .collect();
            expected.sort();
            let got = answered(&mut notebook, ":v/f32", operator, literal).await?;
            if got != expected {
                wrong.push(format!(
                    "(?v {operator} {literal}): {got:?}, expected {expected:?}"
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}
