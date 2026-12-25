//! The corpus on the old expander.

use anyhow::{Context, Result, anyhow};
use dialog_notation::phase::{self, Rule};

use crate::compare::{Outcome, alike, expected, form, forms, settled};
use crate::corpus::{CORPUS, Macro};

/// The old expander with the rules `text` writes.
///
/// `Rules::define` keeps one rule a word, so where a word has several
/// the rules are taken as a prelude's are, all of them at once. That is
/// the same expander with two differences, neither of which shows in a
/// result here: the work of matching is not counted against a bound, and
/// `view/html`, which is Rust and no rule, is not among them.
pub fn expander(text: &str) -> Result<phase::Rules> {
    let written: Vec<_> = forms(text)?.into_iter().filter(Rule::is).collect();
    let refused = |(_, error)| anyhow!("{error}");
    if !several(text) {
        let mut rules = phase::Rules::prelude();
        for rule in &written {
            rules.define(rule).map_err(refused)?;
        }
        return Ok(rules);
    }
    let prelude = forms(phase::expand::PRELUDE)?;
    let rules = prelude
        .iter()
        .chain(&written)
        .map(|rule| {
            Rule::read(rule)
                .map_err(refused)?
                .context("a rule about syntax")
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(phase::Rules::of(rules))
}

/// Whether two of the rules `text` writes expand one word.
fn several(text: &str) -> bool {
    let mut words: Vec<&str> = text
        .split("(expand (")
        .skip(1)
        .filter_map(|rest| rest.split([' ', ')']).next())
        .collect();
    let written = words.len();
    words.sort_unstable();
    words.dedup();
    words.len() < written
}

/// What `rules` make of the form `text` writes: the claims, then the
/// core forms.
///
/// `expanded_all` takes a form that comes to a rule. One that comes to
/// claims alone is a declaration, which a document reads off the steps.
pub fn outcome(rules: &phase::Rules, text: &str) -> Result<Outcome> {
    let form = form(text)?;
    if let Ok(steps) = rules.steps(&form)
        && let Some(last) = steps.last()
        && last
            .forms()
            .iter()
            .all(|form| form.applies() == Some("claim"))
    {
        return Ok(Ok(last.forms().to_vec()));
    }
    Ok(match rules.expanded_all(&form) {
        Err((_, error)) => Err(error.to_string()),
        Ok(None) => Err(format!("{form} is taken by no rule")),
        Ok(Some(expanded)) => Ok(expanded
            .claims
            .into_iter()
            .chain(expanded.cores.iter().map(phase::Core::form))
            .collect()),
    })
}

/// Every case with what the old expander makes of it.
fn outcomes() -> Result<Vec<(String, Outcome)>> {
    let mut outcomes = Vec::new();
    for Macro {
        name, old, cases, ..
    } in CORPUS
    {
        let rules = expander(old).with_context(|| name.to_string())?;
        for case in *cases {
            let name = format!("{name} / {}", case.what);
            let given = outcome(&rules, case.form).with_context(|| name.clone())?;
            outcomes.push((name, given));
        }
    }
    Ok(outcomes)
}

/// `expected.txt` as the old expander gives it now.
#[cfg(not(target_arch = "wasm32"))]
pub fn written() -> Result<String> {
    let mut text = String::from(
        "; What the old expander makes of each form of `corpus.rs`, written by\n\
         ; `cargo run -p dialog-notation --example expander_corpus -- write`.\n\
         ; A variable an expansion made its own is `?name_own` (`compare.rs`).\n",
    );
    for (name, outcome) in outcomes()? {
        text.push_str(&format!("\n# {name}\n"));
        match outcome {
            Err(why) => text.push_str(&format!("! {}\n", settled(&why.replace('\n', " ")))),
            Ok(forms) => {
                for form in forms {
                    text.push_str(&format!("{}\n", settled(&form.to_string())));
                }
            }
        }
    }
    Ok(text)
}

/// Check the old expander against `expected.txt`.
pub fn check() -> Result<()> {
    let kept = expected(include_str!("expected.txt"))?;
    let given = outcomes()?;
    anyhow::ensure!(
        kept.len() == given.len(),
        "{} results are kept of {} cases: write them again",
        kept.len(),
        given.len()
    );
    for ((name, kept), (case, given)) in kept.iter().zip(&given) {
        anyhow::ensure!(name == case, "{name} is kept where {case} stands");
        let same = match (kept, given) {
            (Ok(kept), Ok(given)) => alike(kept, given)?,
            (Err(kept), Err(given)) => *kept == settled(&given.replace('\n', " ")),
            _ => false,
        };
        anyhow::ensure!(same, "{name}: kept {kept:?}, given {given:?}");
    }
    Ok(())
}
