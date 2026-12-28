//! One value read by several facts that may each be missing, of types that
//! have no value in common: it matches where every fact is missing, and the
//! order the reads are written in changes neither that nor whether the body
//! is accepted (#1535). So it is under two names that `=` ties, in every form
//! a body is written in (#1094, #1584).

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
    let mut text =
        String::from("(concept :w/a :the mt.w/a :as any) (concept :w/out :the mt.w/out :as any)");
    for (name, kind, _) in HELD {
        text.push_str(&format!(" (concept :w/{name} :the mt.w/{name} :as {kind})"));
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
                .submit(&format!(
                    "(rule (deduce (?p :w/out* 1)) (?p :w/a 1) {body})"
                ))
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
        for form in [
            "(select (?p :w/a 1) BODY)",
            "(rule (deduce (?p :w/out* 1)) BODY)",
        ] {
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

/// The subjects a row of `rows` begins with.
fn answered(rows: &[String]) -> BTreeSet<String> {
    rows.iter()
        .filter_map(|row| row.trim_start_matches('(').split(' ').next())
        .map(ToString::to_string)
        .collect()
}

/// `(?v = ?w)` holds where both are the same value and where both are
/// missing, and not where one is, so it says what one name in both places
/// does: in a concept, a short `deduce` and one with `:when`, in every order
/// of the premises, and in a select that begins with a plain read, in every
/// order of what follows it. A select that begins with an optional read of
/// another type, or with the `=`, is refused, as it was before.
#[dialog_common::test]
async fn it_holds_two_missing_values_equal_in_every_form_and_order() -> Result<()> {
    let bodies: [(&[&str], &[&str]); 12] = [
        // One name in both places.
        (&["(?p :a/m (option ?v))"], &["z:1", "z:2"]),
        // Two of one type.
        (&["(?p :a/m (option ?w))", "(?v = ?w)"], &["z:1", "z:2"]),
        (&["(?p :a/m (option ?w))", "(?w = ?v)"], &["z:1", "z:2"]),
        // Two that have no value in common.
        (&["(?p :a/b (option ?w))", "(?v = ?w)"], &["z:2"]),
        // One that is nowhere else, by itself and between two that are.
        (&["(?v = ?w)"], &["z:1", "z:2", "z:3", "z:4"]),
        (
            &["(?p :a/m (option ?w))", "(?v = ?o)", "(?o = ?w)"],
            &["z:1", "z:2"],
        ),
        // One that is there makes the other be there.
        (&["(?p :a/m ?w)", "(?v = ?w)"], &["z:1"]),
        (
            &["(?p :a/m (option ?w))", "(?v = ?w)", "(?w < 9)"],
            &["z:1"],
        ),
        (
            &["(?v = ?w)", "({:of ?w :by 2} math-quotient ?q)"],
            &["z:1", "z:3", "z:4"],
        ),
        // What `=` holds of, `unless` leaves out.
        (
            &["(?p :a/m (option ?w))", "(unless (?v = ?w))"],
            &["z:3", "z:4"],
        ),
        // A constant is there.
        (&["(?v = 4)"], &["z:1", "z:3", "z:4"]),
        (&["(?v = ?w)", "(?w = 4)"], &["z:1", "z:3", "z:4"]),
    ];
    let mut differing = Vec::new();
    for (rest, expected) in bodies {
        let expected: BTreeSet<String> = expected.iter().map(ToString::to_string).collect();
        let premises = [&["(?p :a/t ?t)", "(?p :a/n (option ?v))"][..], rest].concat();
        for order in orders(&premises) {
            let body = order.join(" ");
            for form in [
                "",
                "(rule (deduce (?p :c/r* {:t ?t})) BODY)",
                "(rule (deduce (?p :out/r* ?t)) BODY)",
                "(deduce {:when #{BODY} :assert #{(?p :out/r* ?t)}})",
            ] {
                let mut notebook = Notebook::open().await?;
                notebook
                    .submit(
                        r#"(concept :a/t :the xyz.a/t :as text) (concept :a/n :the xyz.a/n :as natural)
                           (concept :a/m :the xyz.a/m :as natural) (concept :a/b :the xyz.a/b :as boolean)
                           (concept :out/r :the xyz.out/r :as text)
                           (concept :c/r :the xyz.c/r :as {:t text})
                           (assert (z:1 :a/t "1" :a/n 4 :a/m 4))
                           (assert (z:2 :a/t "2"))
                           (assert (z:3 :a/t "3" :a/n 4))
                           (assert (z:4 :a/t "4" :a/n 4 :a/m 5))"#,
                    )
                    .await?;
                let ask = match form {
                    "" => format!("(select (?p :a/t ?t) {body})"),
                    rule if rule.contains(":c/r*") => "(select (?p :c/r* {:t ?t}))".to_string(),
                    _ => "(select (?p :out/r* ?t))".to_string(),
                };
                let mut said = Vec::new();
                let mut rows = Vec::new();
                for text in [form.replace("BODY", &body), ask] {
                    match notebook.submitted(&text).await {
                        Ok((found, told)) => {
                            rows = found;
                            said.extend(told.into_iter().map(|told| told.message));
                        }
                        Err(refused) => {
                            rows.clear();
                            said.push(format!("{refused:#}"));
                            break;
                        }
                    }
                }
                let found = answered(&rows);
                if found != expected {
                    differing.push(format!("{form} {body}: {found:?} {said:?}"));
                }
            }
        }
    }
    assert!(
        differing.is_empty(),
        "{} differ: {:#?}",
        differing.len(),
        &differing[..differing.len().min(40)]
    );
    Ok(())
}

/// What a head says of a variable that `=` ties to one that may be missing
/// is what it says of that one: a record leaves the member out, a count
/// counts none, and a list of it concludes nothing. A head that is the value
/// itself is refused for both, in the map and in the row. A pair that
/// nothing else says is no condition, and the rule is the one without it.
#[dialog_common::test]
async fn it_writes_a_tied_value_that_is_missing_as_it_does_the_one_it_is_tied_to() -> Result<()> {
    let submitted = async |rule: &str| -> Result<Vec<String>> {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(
                r#"(concept :a/t :the xyz.a/t :as text) (concept :a/n :the xyz.a/n :as natural)
                   (concept :out/r :the xyz.out/r :as any)
                   (assert (z:1 :a/t "1" :a/n 4)) (assert (z:2 :a/t "2"))"#,
            )
            .await?;
        notebook.submitted(rule).await?;
        Ok(notebook.submitted("(select (?p :out/r* ?r))").await?.0)
    };
    let written = async |head: &str, body: &str| -> Result<Vec<String>> {
        let rule = format!("(deduce {{:when #{{{body}}} :assert #{{(?p :out/r* {head})}}}})");
        submitted(&rule).await
    };
    let read = "(?p :a/t ?t) (?p :a/n (option ?v))";
    for (head, second) in [
        ("{:x V}", Some("{}")),
        ("(count V)", Some("0")),
        ("V", None),
        ("[V]", None),
        ("{:in [V]}", None),
    ] {
        let one = written(&head.replace('V', "?v"), read).await;
        if head.contains("[V]") {
            for (tie, name) in [
                ("", "?v"),
                ("(?v = ?w)", "?w"),
                ("(?v = ?o) (?w = ?o)", "?w"),
            ] {
                let refused = written(&head.replace('V', name), &format!("{read} {tie}")).await;
                let refused = refused.expect_err("a tuple with a part that may be missing");
                assert!(
                    matches!(
                        refused.downcast_ref(),
                        Some(Error::PartMissing(_, part, _)) if part == name
                    ),
                    "{head} {tie}: {refused:#}"
                );
            }
        } else if head != "V" {
            let missing = second.map(|value| format!("(z:2 :out/r* {value})"));
            let found = one?;
            assert_eq!(
                found.iter().find(|row| row.starts_with("(z:2")),
                missing.as_ref()
            );
            for tie in ["(?v = ?w)", "(?w = ?v)", "(?v = ?o) (?w = ?o)"] {
                let tied = written(&head.replace('V', "?w"), &format!("{read} {tie}")).await?;
                assert_eq!(tied, found, "{head} {tie}");
            }
        } else {
            let row = format!("(rule (deduce (?p :out/r* ?w)) {read} (?v = ?w))");
            let tied = written("?w", &format!("{read} (?v = ?w)")).await;
            for refused in [one, tied, submitted(&row).await] {
                let said = format!("{:#}", refused.expect_err("a bare head"));
                assert!(said.contains("only an optional premise binds"), "{said}");
            }
        }
    }
    let plain = written("?t", "(?p :a/t ?t)").await?;
    assert_eq!(plain.len(), 2, "{plain:?}");
    assert_eq!(written("?t", "(?p :a/t ?t) (?x = ?y)").await?, plain);
    let row = submitted("(rule (deduce (?p :out/r* ?t)) (?p :a/t ?t) (?x = ?y))").await?;
    assert_eq!(row, plain);
    Ok(())
}
