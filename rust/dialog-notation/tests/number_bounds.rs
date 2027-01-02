//! A comparison meets the number that the claim's type reads, exactly: the
//! bound `(?v <= 3)` holds of a stored `3.5` under `integer`, which reads
//! it as `3`, and not under `float` or `any`, and `3.0` bounds as `3` does
//! (#1174). In a select, a rule, a concept and an `unless`, under both
//! cardinalities, asked anew and kept live. A rule is asked with the
//! comparison before the read as well; the first form of a select may be
//! its head, so none begins with a comparison.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Context as _, Result};
use dialog_notation::live::Live;

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// The numbers stored, as they are spelled, each twice itself: halves are
/// the only fractions here, so the double is whole and compares exactly.
const STORED: [(&str, i128); 10] = [
    ("3", 6),
    ("3.0", 6),
    ("3.5", 7),
    ("2.5", 5),
    ("4", 8),
    ("0", 0),
    ("-2", -4),
    ("-2.5", -5),
    ("9007199254740993", 2 * 9_007_199_254_740_993),
    ("9007199254740992.0", 2 * 9_007_199_254_740_992),
];

const BOUNDS: [(&str, i128); 7] = [
    ("3", 6),
    ("3.0", 6),
    ("3.5", 7),
    ("-2", -4),
    ("0", 0),
    ("9007199254740992", 2 * 9_007_199_254_740_992),
    ("9007199254740992.0", 2 * 9_007_199_254_740_992),
];

type Holds = fn(&i128, &i128) -> bool;
const COMPARISONS: [(&str, Holds); 4] = [
    ("<", i128::lt),
    ("<=", i128::le),
    (">", i128::gt),
    (">=", i128::ge),
];

/// Twice the number that a claim of type `word` reads of `number`, which is
/// twice the one stored: a whole type rounds down, `natural` reads no number
/// below zero, and a `float` reads the float nearest it.
fn read(word: &str, number: i128) -> Option<i128> {
    match word {
        "natural" if number < 0 => None,
        "natural" | "integer" => Some(number.div_euclid(2) * 2),
        "float" => Some(number as f64 as i128),
        _ => Some(number),
    }
}

/// The entities of `rows`, each printed `(p:1 …)`.
fn entities(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| row.strip_prefix(['(', '['])?.split(' ').next())
        .map(ToString::to_string)
        .collect()
}

async fn compared(word: &str, many: &str) -> Result<Vec<String>> {
    let mut document = format!(
        "(concept :x/typed :the nb.x/n :as {word}) (concept :x/all :the nb.x/n :as any)\n\
         (concept :x/is :the nb.x/is :as boolean)\n"
    );
    let mut asked = Vec::new();
    for (at, (bound, limit)) in BOUNDS.iter().enumerate() {
        for (by, (sign, holds)) in COMPARISONS.iter().enumerate() {
            let is = format!("(?p :x/typed{many} ?v)");
            let test = format!("(?v {sign} {bound})");
            let met: BTreeSet<String> = STORED
                .iter()
                .enumerate()
                .filter(|(_, (_, number))| {
                    read(word, *number).is_some_and(|read| holds(&read, limit))
                })
                .map(|(at, _)| format!("p:{at}"))
                .collect();
            let unmet = STORED
                .iter()
                .enumerate()
                .filter(|(_, (_, number))| {
                    read(word, *number).is_some_and(|read| !holds(&read, limit))
                })
                .map(|(at, _)| format!("p:{at}"))
                .collect();
            let name = format!("{at}x{by}");
            document += &format!(
                "(concept :o/r{name} :the nb.o/r{name} :as boolean) (concept :o/s{name} :the nb.o/s{name} :as boolean)\n\
                 (concept :o/u{name} :the nb.o/u{name} :as boolean)\n\
                 (rule (deduce (?p :o/r{name} true)) {is} {test})\n\
                 (rule (deduce (?p :o/s{name} true)) {test} {is})\n\
                 (rule (deduce (?p :o/u{name} true)) {is} (unless {test}))\n\
                 (concept :k/c{name} :the demo.k/c{name} :as {{:x entity}})
                 (rule (deduce (?p :k/c{name} {{:x ?p}})) {is} {test})\n"
            );
            for (select, expected) in [
                (asking(&format!("{is} {test}")), &met),
                (asking(&format!("{is} (unless {test})")), &unmet),
                (format!("(select (?p :o/r{name} true))"), &met),
                (format!("(select (?p :o/s{name} true))"), &met),
                (format!("(select (?p :o/u{name} true))"), &unmet),
                (format!("(select (?p :k/c{name} {{:x ?p}}))"), &met),
            ] {
                asked.push((select, expected.clone()));
            }
        }
    }
    let mut notebook = Notebook::open().await?;
    let (_, said) = notebook.submit(&document).await.context("the rules")?;
    assert!(said.iter().all(|it| it.refusal.is_none()), "{said:?}");

    let stack = notebook.branch.stack().perform(&notebook.operator).await?;
    let mut live = Vec::new();
    for (select, expected) in &asked {
        let query = notebook.select(select).with_context(|| select.clone())?;
        // Keeps the rule that a select of facts is reported by in place.
        let standing = Live::over(stack.clone()).standing(&query)?;
        let mut held = stack.subscription(query.select.clone());
        held.poll(&notebook.operator).await?;
        live.push((select, expected, held, standing));
    }
    for (at, (number, _)) in STORED.iter().enumerate() {
        notebook
            .submit(&format!("(assert (p:{at} :x/all{many} {number}))"))
            .await?;
    }

    let mut wrong = Vec::new();
    for (select, expected, mut held, _standing) in live {
        let found = entities(&notebook.submit(select).await?.0);
        if found != *expected {
            wrong.push(format!("{word}: {select}: {found:?}, not {expected:?}"));
        }
        held.poll(&notebook.operator).await?;
        if held.results().len() != expected.len() {
            let rows = held.results().len();
            wrong.push(format!(
                "{word}: {select}: live {rows} rows, not {expected:?}"
            ));
        }
    }
    Ok(wrong)
}

#[dialog_common::test]
async fn it_compares_the_number_the_claims_type_reads() -> Result<()> {
    let mut wrong = Vec::new();
    for word in ["natural", "integer", "float", "any"] {
        for many in ["*", ""] {
            wrong.extend(compared(word, many).await?);
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}
