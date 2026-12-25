//! The corpus on the driver (`dialog_notation::syntax_rules`), beside
//! what the old expander gave.
//!
//! ```sh
//! cargo test -p dialog-notation --example expander_corpus -- --nocapture
//! ```
//!
//! prints what it says of each form, both ways of evaluating. A macro has
//! to pass, but one the engine alone does not read yet, which has to fail
//! there: when it passes, the wait is over and `corpus.rs` is to say so.

use anyhow::{Context, Result, bail};
use dialog_notation::phase;
use dialog_notation::syntax_rules::{Eval, Rules};
use dialog_peer::helpers::test_session_with_peer;

use crate::compare::{Outcome, alike, expected, form, forms};
use crate::corpus::{CORPUS, Case};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// What a form is to come to: what a decision says, or else what the old
/// expander gave.
fn wanted(case: &Case, kept: &Outcome) -> Result<Outcome> {
    Ok(match &case.decided {
        None => kept.clone(),
        Some(decided) => match decided.forms {
            Some(text) => Ok(forms(text)?),
            None => Err(decided.why.to_string()),
        },
    })
}

/// The core forms and claims `given` comes to. The driver leaves a form
/// of the notation's own spelling as it is, a `concept` or an `effect`,
/// and the prelude brings it to its core form while there is a prelude.
fn finished(given: &[dialog_notation::Syntax]) -> Outcome {
    let prelude = phase::Rules::prelude();
    let mut finished = Vec::new();
    for form in given {
        if form.applies() == Some("claim") {
            finished.push(form.clone());
            continue;
        }
        match prelude.expanded_all(form) {
            Err((_, error)) => return Err(error.to_string()),
            Ok(None) => return Err(format!("{form} is no core form")),
            Ok(Some(expanded)) => {
                finished.extend(expanded.claims);
                finished.extend(expanded.cores.iter().map(phase::Core::form));
            }
        }
    }
    Ok(finished)
}

/// Whether the driver's outcome is the one wanted. A refusal is compared
/// as a refusal: the driver says why in its own words.
fn same(wanted: &Outcome, given: &Outcome) -> Result<bool> {
    Ok(match (wanted, given) {
        (Ok(wanted), Ok(given)) => alike(wanted, given)?,
        (Err(_), Err(_)) => true,
        _ => false,
    })
}

/// The driver gives every form of the corpus what is wanted of it.
#[dialog_common::test]
async fn the_driver_gives_what_is_wanted() -> Result<()> {
    given_by(Eval::Inverted).await
}

/// So does the engine alone, but for the macros it does not read yet.
#[dialog_common::test]
async fn the_engine_alone_gives_what_is_wanted() -> Result<()> {
    given_by(Eval::Engine).await
}

async fn given_by(eval: Eval) -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let kept = expected(include_str!("expected.txt"))?;
    let mut differ = Vec::new();
    for entry in CORPUS {
        let mut told = |what: &str, passed: bool, said: String| {
            let waits = eval == Eval::Engine && entry.waits.is_some();
            let state = match (passed, waits) {
                (true, false) => "same",
                (true, true) => "SAME, and is said to wait",
                (false, true) => "waits",
                (false, false) => "DIFFERS",
            };
            println!("CORPUS {} / {what}: {state}{said}", entry.name);
            if passed == waits {
                differ.push(format!("{} / {what}: {state}{said}", entry.name));
            }
        };
        if entry.new.is_empty() {
            println!("CORPUS {}: not written", entry.name);
            continue;
        }
        let rules = match Rules::read_by(entry.new, eval) {
            Ok(rules) => rules,
            Err(error) => {
                told("its rules", false, format!(": {error}"));
                continue;
            }
        };
        for case in entry.cases {
            let name = format!("{} / {}", entry.name, case.what);
            let (_, kept) = kept
                .iter()
                .find(|(held, _)| *held == name)
                .with_context(|| format!("{name} is not in expected.txt"))?;
            let wanted = wanted(case, kept)?;
            let written = form(case.respelled.unwrap_or(case.form))?;
            // One form a call, so a form refused does not hide another.
            let given = match rules.expand(&[written], &operator).await?.remove(0) {
                Ok(expanded) => {
                    for warning in &expanded.warnings {
                        println!("CORPUS {name}: warns: {warning}");
                    }
                    finished(&expanded.forms)
                }
                Err(error) => Err(error.to_string()),
            };
            let passed = same(&wanted, &given)?;
            let said = match &given {
                Ok(forms) if !passed => format!(
                    ": {}",
                    forms
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                        .join(" ")
                ),
                Err(why) => format!(": {why}"),
                Ok(_) => String::new(),
            };
            told(case.what, passed, said);
        }
    }
    if !differ.is_empty() {
        bail!("the driver differs:\n{}", differ.join("\n"));
    }
    Ok(())
}
