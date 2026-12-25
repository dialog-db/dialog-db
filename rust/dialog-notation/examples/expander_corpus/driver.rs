//! The corpus on the driver (`dialog_notation::syntax_rules`), beside
//! what the old expander gave.
//!
//! This file is not built where it stands: the driver is not on this
//! branch. On a branch that has it, add to `main.rs`
//!
//! ```rust,no_run
//! # #[cfg(any())]
//! #[cfg(test)]
//! mod driver;
//! ```
//!
//! and run
//!
//! ```sh
//! cargo test -p dialog-notation --features repository \
//!   --example expander_corpus -- driver --nocapture
//! ```
//!
//! A macro with nothing in `waits` has to pass. One that waits is run
//! too, and what the driver says of it is printed: when it passes, the
//! wait is over and `corpus.rs` says so too late.

use anyhow::{Context, Result, bail};
use dialog_notation::phase;
use dialog_notation::syntax_rules::Rules;
use dialog_peer::helpers::test_session_with_peer;

use crate::compare::{Outcome, alike, expected, form, forms};
use crate::corpus::{CORPUS, Case};

/// `text` as the driver reads it today. Each step is a spelling the
/// driver has yet to take up, to be deleted when it has: the starred
/// relation of an expansion, a rule written with `concept`, and an error
/// that says where it is as well as why.
fn today(text: &str) -> String {
    let text = text
        .replace(":syntax/expansion*", ":syntax/expansion")
        .lines()
        .map(|line| match line.strip_prefix("(concept (?") {
            Some(rest) => format!("(deduce (?{rest}\n"),
            None => format!("{line}\n"),
        })
        .collect::<String>();
    let mut parts = text.split(":syntax/error* {:at ");
    let mut read = parts.next().unwrap_or_default().to_string();
    for part in parts {
        let (_, why) = part.split_once(":reason ").unwrap_or_default();
        read.push_str(":syntax/error* ");
        read.push_str(&why.replacen("\"})", "\")", 1));
    }
    read
}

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

/// The driver gives every form of the corpus what is wanted of it, for
/// each macro that waits for nothing.
#[dialog_common::test]
async fn the_driver_gives_what_is_wanted() -> Result<()> {
    let (operator, _profile) = test_session_with_peer().await;
    let kept = expected(include_str!("expected.txt"))?;
    let mut differ = Vec::new();
    for entry in CORPUS {
        let mut told = |what: &str, passed: bool, said: String| {
            let state = match (passed, entry.waits) {
                (true, None) => "same",
                (true, Some(_)) => "same, and is said to wait",
                (false, Some(_)) => "waits",
                (false, None) => "DIFFERS",
            };
            println!("CORPUS {} / {what}: {state}{said}", entry.name);
            if !passed && entry.waits.is_none() {
                differ.push(format!("{} / {what}{said}", entry.name));
            }
        };
        if entry.new.is_empty() {
            println!("CORPUS {}: not written", entry.name);
            continue;
        }
        let rules = match Rules::read(&today(entry.new)) {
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
                Ok(expanded) => finished(&expanded.forms),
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
