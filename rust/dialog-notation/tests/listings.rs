//! What is written into a claim that lists its cases is checked by the
//! cases, not by how a listing is written (#1253): a listing within the
//! claim's is taken, whatever order either lists its cases in, and one
//! that lists a case the claim does not is refused.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_notation::{Analyzer, Error, Step, check};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

/// Every order of `cases`, each written as a listing.
fn listings(cases: &[&str]) -> Vec<String> {
    orders(cases)
        .iter()
        .map(|order| format!("[{}]", order.join(" ")))
        .collect()
}

/// The claims every program here is checked beside: a value and a record's
/// member that list `from`, and what is written into, which lists `into`.
fn claims(from: &str, into: &str) -> String {
    format!(
        "(claim (:app/button {{:html any}}) :xyz.app/button)
         (claim (:c/label text) :xyz.c/label)
         (claim (:c/v {from}) :xyz.c/v)
         (claim (:c/r {{:m {from}}}) :xyz.c/r)
         (claim (:out/v* {into}) :xyz.out/v)
         (claim (:out/r* {{:m {into}}}) :xyz.out/r)
         (claim (:send/v {{:x {into}}}) :xyz.send/v)"
    )
}

/// Each way to write a value into the claim, by name.
const WRITES: [(&str, &str); 7] = [
    ("rule", "(deduce (?t :out/v* ?v) (?t :c/v ?v))"),
    ("tied", "(deduce (?t :out/v* ?v) (?t :c/v ?w) (?v = ?w))"),
    ("member", "(deduce (?t :out/v* ?v) (?t :c/r {:m ?v}))"),
    ("into", "(deduce (?t :out/r* {:m ?v}) (?t :c/v ?v))"),
    (
        "effect",
        "(effect (?t :c/v ?v) :name :app/e (assert (?t :out/v* ?v)))",
    ),
    (
        "retract",
        "(effect (?t :c/v ?v) :name :app/e (retract (?t :out/v* ?v)))",
    ),
    (
        "send",
        "(view/html (?c :app/button [:button {:onclick (:send/v! {:x ?v})} ?l])
           (?c :c/label ?l) (?c :c/v ?v))",
    ),
];

/// What `write` is refused with beside `claims`; `None` where it is taken.
fn refusal(claims: &str, write: &str) -> Result<Option<Error>> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let declared = check(&mut analyzer, claims);
    if let Some(refused) = declared.refusals().next() {
        return Err(anyhow!("{claims}: {}", refused.message));
    }
    let checked = check(&mut analyzer, write);
    checked
        .refusals()
        .next()
        .map(|refused| {
            refused
                .refusal
                .clone()
                .ok_or_else(|| anyhow!("{write}: {}", refused.message))
        })
        .transpose()
}

/// A listing of the claim's cases, or of some of them, is taken in every
/// order of both.
#[dialog_common::test]
fn it_takes_a_listing_within_the_claims_in_any_order() -> Result<()> {
    let into = listings(&[":done", ":huge", ":todo"]);
    for cases in [
        &[":done"][..],
        &[":todo", ":done"],
        &[":todo", ":huge", ":done"],
    ] {
        for from in listings(cases) {
            for into in &into {
                for (name, write) in WRITES {
                    let refused = refusal(&claims(&from, into), write)?;
                    assert!(refused.is_none(), "{name} {from} {into}: {refused:?}");
                }
            }
        }
    }
    Ok(())
}

/// A listing with a case the claim does not list is refused in every
/// order of both: `Error::Unlisted`
/// where a definition asserts it, and `Error::Mistyped` where a page sends
/// it or an effect retracts it.
#[dialog_common::test]
fn it_refuses_a_case_the_claim_does_not_list_in_any_order() -> Result<()> {
    for cases in [&[":done", ":other"][..], &[":other"], &[":a", ":b"]] {
        for from in listings(cases) {
            for into in listings(&[":done", ":todo"]) {
                let claims = claims(&from, &into);
                for (name, write) in WRITES {
                    let refused = refusal(&claims, write)?;
                    let unlisted = matches!(name, "rule" | "tied" | "member" | "into" | "effect");
                    assert!(
                        match &refused {
                            Some(Error::Unlisted(refused)) =>
                                unlisted && refused.bound == from && refused.listing == into,
                            Some(Error::Mistyped(refused)) => {
                                !unlisted && refused.bound == from && refused.declared == into
                            }
                            _ => false,
                        },
                        "{name} {from} {into}: {refused:?}"
                    );
                }
            }
        }
    }
    Ok(())
}

/// A rule reads what it reads and is one rule however the listing it
/// reads is written, read through a concept's member as well.
#[dialog_common::test]
fn it_makes_one_rule_however_a_listing_is_written() -> Result<()> {
    let concept = "(concept (?x :k/r* {:a ?v}) (?x :c/v ?v))";
    for write in [
        "(deduce (?t :out/v* ?v) (?t :c/v ?v))",
        "(deduce (?t :out/v* ?v) (?t :k/r* {:a ?v}))",
    ] {
        let mut names = Vec::new();
        for from in listings(&[":done", ":todo"]) {
            for into in listings(&[":done", ":todo"]) {
                let mut analyzer = Analyzer::new()?;
                check(&mut analyzer, &claims(&from, &into));
                check(&mut analyzer, concept);
                let checked = check(&mut analyzer, write);
                assert_eq!(checked.refusals().count(), 0, "{write} {from} {into}");
                let rules: Vec<String> = checked
                    .steps()
                    .iter()
                    .filter_map(|step| match step {
                        Step::Deduce(rule) => Some(rule.this().to_string()),
                        _ => None,
                    })
                    .collect();
                assert!(!rules.is_empty(), "{write}");
                names.push(rules);
            }
        }
        names.dedup();
        assert_eq!(names.len(), 1, "{write}: {names:?}");
    }
    Ok(())
}

/// What is taken concludes: directly, through a concept and through a
/// concept's member, in every order of both listings.
#[dialog_common::test]
async fn it_concludes_a_case_of_a_listing_within_the_claims() -> Result<()> {
    for from in [&[":done"][..], &[":todo", ":done"]]
        .iter()
        .flat_map(|cases| listings(cases))
    {
        for into in listings(&[":done", ":todo"]) {
            for forms in [
                "(deduce (?t :out/v* ?v) (?t :c/v ?v))",
                "(concept (?x :k/w* ?v) (?x :c/v ?v)) (deduce (?t :out/v* ?v) (?t :k/w* ?v))",
                "(concept (?x :k/r* {:a ?v}) (?x :c/v ?v))
                 (deduce (?t :out/v* ?v) (?t :k/r* {:a ?v}))",
            ] {
                let mut notebook = Notebook::open().await?;
                notebook.submit(&claims(&from, &into)).await?;
                notebook.submit("(assert (c:1 :c/v :done))").await?;
                notebook.submit(forms).await?;
                assert_eq!(
                    notebook.submit("(select (?t :out/v* ?v))").await?.0,
                    ["(c:1 :out/v* :done)"],
                    "{from} {into} {forms}"
                );
            }
        }
    }
    Ok(())
}
