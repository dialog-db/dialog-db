//! A comparison of a `float` read with a number written out, at and near
//! the whole numbers a float rounds, answers as the stored float compared
//! with the float nearest the number, for every comparison.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::cmp::Ordering;

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = r#"
(concept :v/f :the xyz.v/f :as float)
(concept :v/i :the xyz.v/i :as integer)
(concept :v/n :the xyz.v/n :as natural)"#;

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
        .submit(&format!(
            "(query (deduce (my:row :my/row* [?p ?v])) (?p {attribute} ?v) {clause})"
        ))
        .await
    {
        Ok(answered) => answered,
        Err(error) => return Ok(vec![format!("refused: {error:#}")]),
    };
    let mut subjects: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.trim_start_matches(['(', '['])
                .split([' ', ']'])
                .next()
                .map(str::to_string)
        })
        .collect();
    subjects.sort();
    Ok(subjects)
}

/// Every comparison of a `float` read with a number written out at and near
/// where a float rounds answers as the stored float compared with the
/// float nearest the number: 2^53 + 1 is no float, and is compared as 2^53.
#[dialog_common::test]
async fn it_compares_a_float_read_with_the_float_nearest_a_number_at_every_boundary() -> Result<()>
{
    const WHOLE: f64 = 9_007_199_254_740_992.0;
    let above = 0.1f64.next_up();
    let below = 0.1f64.next_down();
    let stored: [(&str, f64); 6] = [
        ("x:1", below),
        ("x:2", 0.1),
        ("x:3", above),
        ("x:4", WHOLE),
        ("x:5", 0.0),
        ("x:6", WHOLE.next_up()),
    ];
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for (subject, value) in stored {
        notebook
            .submit(&format!("(assert ({subject} :v/f {}))", pointed(value)))
            .await?;
    }
    let literals: Vec<String> = [0.1, below, above]
        .iter()
        .map(|literal| pointed(*literal))
        .chain(
            [
                "9007199254740991",
                "9007199254740992",
                "9007199254740993",
                "9007199254740994",
                "9007199254740995",
            ]
            .map(String::from),
        )
        .collect();
    let mut wrong = Vec::new();
    for literal in &literals {
        let nearest: f64 = literal.parse()?;
        for operator in OPERATORS {
            let mut expected: Vec<String> = stored
                .iter()
                .filter(|(_, value)| {
                    let ordering = value.partial_cmp(&nearest);
                    ordering.is_some_and(|ordering| holds(operator, ordering))
                })
                .map(|(subject, _)| subject.to_string())
                .collect();
            expected.sort();
            let got = answered(&mut notebook, ":v/f", operator, literal).await?;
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
