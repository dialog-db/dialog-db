//! One value read by several facts that may each be missing, of types that
//! have no value in common: it matches where every fact is missing, and the
//! order the reads are written in changes neither that nor whether the body
//! is accepted (#1535).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// A relation of each type, and the values subjects hold under it. Some are
/// numbers one of the other number types does not hold, `-3` and `4.5`.
const HELD: [(&str, &str, &[&str]); 5] = [
    ("n", "natural", &["4", "0"]),
    ("i", "integer", &["4", "-3"]),
    ("f", "float", &["4.0", "4.5"]),
    ("t", "text", &["\"t\""]),
    ("b", "boolean", &["true"]),
];

/// The claims of every relation read and written here.
fn claims() -> String {
    let mut text = String::from("(claim (:w/a any) :mt.w/a) (claim (:w/out* any) :mt.w/out)");
    for (name, kind, _) in HELD {
        text.push_str(&format!(" (claim (:w/{name} {kind}) :mt.w/{name})"));
    }
    text
}

/// What each subject holds: nothing, one value, or a value of each of two
/// relations, every one of them once.
fn subjects() -> Vec<Vec<(&'static str, &'static str)>> {
    let each: Vec<(&str, &str)> = HELD
        .iter()
        .flat_map(|(name, _, values)| values.iter().map(|value| (*name, *value)))
        .collect();
    let mut subjects = vec![Vec::new()];
    for (at, one) in each.iter().enumerate() {
        subjects.push(vec![*one]);
        for other in &each[at + 1..] {
            if other.0 != one.0 {
                subjects.push(vec![*one, *other]);
            }
        }
    }
    subjects
}

/// Every order of `items`.
fn orders<'a>(items: &[&'a str]) -> Vec<Vec<&'a str>> {
    if items.len() < 2 {
        return vec![items.to_vec()];
    }
    let mut all = Vec::new();
    for at in 0..items.len() {
        let mut rest = items.to_vec();
        let first = rest.remove(at);
        for mut order in orders(&rest) {
            order.insert(0, first);
            all.push(order);
        }
    }
    all
}

/// The premises that read `?x` under each of `names`, where it may be missing.
fn reads(names: &[&str]) -> String {
    let read = |name: &&str| format!("(?p :w/{name} (option ?x))");
    names.iter().map(read).collect::<Vec<_>>().join(" ")
}

#[dialog_common::test]
async fn it_matches_reads_of_no_common_type_where_all_are_missing_in_any_order() -> Result<()> {
    let subjects = subjects();
    let mut facts = String::new();
    for (at, held) in subjects.iter().enumerate() {
        facts.push_str(&format!(" (assert (p:{at} :w/a 1))"));
        for (name, value) in held {
            facts.push_str(&format!(" (assert (p:{at} :w/{name} {value}))"));
        }
    }
    for names in [
        &["n", "t"][..],
        &["n", "i", "t"],
        &["n", "i", "b"],
        &["n", "f", "t"],
        &["n", "f", "b"],
        &["i", "f", "t"],
        &["i", "f", "b"],
        &["n", "i", "f", "t"],
    ] {
        let expected: BTreeSet<String> = subjects
            .iter()
            .enumerate()
            .filter(|(_, held)| held.iter().all(|(name, _)| !names.contains(name)))
            .map(|(at, _)| format!("p:{at}"))
            .collect();
        for order in orders(names) {
            let body = reads(&order);
            let mut notebook = Notebook::open().await?;
            notebook.submit(&claims()).await?;
            notebook.submit(&facts).await?;
            let selected = notebook
                .submit(&format!("(select (?p :w/a 1) {body})"))
                .await?;
            notebook
                .submit(&format!("(deduce (?p :w/out* 1) (?p :w/a 1) {body})"))
                .await?;
            let deduced = notebook.submit("(select (?p :w/out* 1))").await?;
            for (rows, _) in [selected, deduced] {
                let found: BTreeSet<String> = rows
                    .iter()
                    .filter_map(|row| row.trim_start_matches('(').split(' ').next())
                    .map(ToString::to_string)
                    .collect();
                assert_eq!(found, expected, "{body}");
            }
        }
    }
    Ok(())
}

/// Two number types, neither holding the other's numbers, stay refused with
/// no read of a third kind beside them, in the same words in either order.
#[dialog_common::test]
fn it_refuses_two_number_types_that_may_be_missing_alike_in_any_order() -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    analyzer.applied(&check(&analyzer, &claims()));
    for names in [&["n", "i"][..], &["n", "f"], &["i", "f"], &["n", "i", "f"]] {
        for form in ["(select (?p :w/a 1) BODY)", "(deduce (?p :w/out* 1) BODY)"] {
            let mut said = BTreeSet::new();
            for order in orders(names) {
                let text = form.replace("BODY", &reads(&order));
                let checked = check(&analyzer, &text);
                let refused = checked.refusals().next().map(|said| said.refusal.clone());
                match refused {
                    Some(Some(Error::Unsupported(why))) => said.insert(why),
                    other => panic!("{text}: {other:?}"),
                };
            }
            assert_eq!(said.len(), 1, "{form} {names:?}: {said:#?}");
        }
    }
    Ok(())
}
