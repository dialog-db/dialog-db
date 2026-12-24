//! One rule is one rule however it is written: every spelling of it is
//! stored under one entity, so two replicas whose authors wrote it
//! differently hold one rule and not two (#1526, #1541).
//!
//! Each case here is written with a constant in place and tied by `=`,
//! either side first, its premises in every order and its variables
//! renamed, in each form a rule is written in. What is still several rules
//! is listed in [`APART`], and a case that becomes one fails until it is
//! taken off that list.
//!
//! This is not every spelling. Left out: a premise that names a layer
//! (`:in`), folds, arithmetic (an exchanged sum, `{:of ?n :with 1}` and
//! `{:of 1 :with ?n}`, among it), `coalesce`, `(option …)`, a constant
//! under a key or in a list, views and macros, a rule asserting several
//! facts, a `retract`, a number read as two types, the name of an effect,
//! a head field named in digits, and a body that arrives already stored,
//! which nothing here lifts.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::{Result, anyhow};
use dialog_notation::{Analyzer, Step, check};

#[path = "support/spellings.rs"]
mod spellings;
use spellings::spellings;

const CLAIMS: &str = "(claim (:c/b text) :xyz.c/b)
    (claim (:c/other* any) :xyz.c/other)
    (claim (:c/s text) :xyz.c/s)
    (claim (:c/k keyword) :xyz.c/k)
    (claim (:c/n integer) :xyz.c/n)
    (claim (:c/m integer) :xyz.c/m)
    (claim (:c/r {:x text}) {:the :xyz.c/r})
    (claim (:out/v* any) :xyz.out/v)";

/// What a rule is written as, what it concludes at `VALUE` and its
/// premises at `%`.
const FORMS: [(&str, &str); 5] = [
    ("deduce", "(deduce (?t :out/v* VALUE) %)"),
    ("concept", "(concept (?t :k/v* {:v VALUE}) %)"),
    (
        "deduce, core",
        "(deduce {:when #{%} :assert #{(?t :out/v* VALUE)}})",
    ),
    (
        "effect",
        "(effect (?t :c/other* ?o) :name :app/e % (assert (?t :out/v* VALUE)))",
    ),
    (
        "induce, core",
        "(induce {:when #{%} :assert #{(?t :out/v* VALUE)}})",
    ),
];

/// A rule: what it is called, and the ways it is written, each what it
/// concludes and its premises.
type Case = (
    &'static str,
    &'static [(&'static str, &'static [&'static str])],
);

const B: &str = "(?t :c/b ?b)";

const CASES: &[Case] = &[
    (
        "a keyword concluded",
        &[
            (":tui", &[B]),
            ("?v", &[B, "(?v = :tui)"]),
            ("?v", &[B, "(:tui = ?v)"]),
            ("?v", &[B, "(?v = ?w)", "(?w = :tui)"]),
        ],
    ),
    (
        "a text concluded",
        &[
            ("\"a\"", &[B]),
            ("?v", &[B, "(?v = \"a\")"]),
            ("?v", &[B, "(\"a\" = ?v)"]),
        ],
    ),
    (
        "a boolean concluded",
        &[
            ("true", &[B]),
            ("?v", &[B, "(?v = true)"]),
            ("?v", &[B, "(true = ?v)"]),
        ],
    ),
    (
        "an entity concluded",
        &[
            ("n:1", &[B]),
            ("?v", &[B, "(?v = n:1)"]),
            ("?v", &[B, "(n:1 = ?v)"]),
        ],
    ),
    (
        "a keyword read",
        &[
            ("?b", &[B, "(?t :c/k :tui)"]),
            ("?b", &[B, "(?t :c/k ?k)", "(?k = :tui)"]),
            ("?b", &[B, "(?t :c/k ?k)", "(:tui = ?k)"]),
        ],
    ),
    (
        "a text read under `unless`",
        &[
            ("?b", &[B, "(unless (?t :c/s \"a\"))"]),
            ("?b", &[B, "(unless (?t :c/s ?s))", "(?s = \"a\")"]),
        ],
    ),
    (
        "a text in a pattern",
        &[
            ("?b", &[B, "(?t :c/r {:x \"a\"})"]),
            ("?b", &[B, "(?t :c/r {:x ?x})", "(?x = \"a\")"]),
        ],
    ),
    (
        "two variables tied",
        &[
            ("?b", &[B, "(?t :c/s ?b)"]),
            ("?b", &[B, "(?t :c/s ?s)", "(?b = ?s)"]),
            ("?b", &[B, "(?t :c/s ?s)", "(?s = ?b)"]),
            ("?s", &[B, "(?t :c/s ?s)", "(?s = ?b)"]),
        ],
    ),
    (
        "an order turned",
        &[
            ("?b", &[B, "(?t :c/n ?n)", "(?n > 3)"]),
            ("?b", &[B, "(?t :c/n ?n)", "(3 < ?n)"]),
        ],
    ),
    (
        "an order of two reads turned",
        &[
            ("?b", &[B, "(?t :c/n ?n)", "(?t :c/m ?m)", "(?n >= ?m)"]),
            ("?b", &[B, "(?t :c/n ?n)", "(?t :c/m ?m)", "(?m <= ?n)"]),
        ],
    ),
    (
        "a number concluded",
        &[("3", &[B]), ("?v", &[B, "(?v = 3)"])],
    ),
    (
        "a number read",
        &[
            ("?b", &[B, "(?t :c/n 3)"]),
            ("?b", &[B, "(?t :c/n ?n)", "(?n = 3)"]),
        ],
    ),
];

/// The core forms and an effect, where nothing is lifted yet (#1541).
const NOT_LIFTED: &[&str] = &["deduce, core", "effect", "induce, core"];

/// Every form.
const EVERY: &[&str] = &[
    "deduce",
    "concept",
    "deduce, core",
    "effect",
    "induce, core",
];

/// Every form but `concept`, the one that lifts a number tied in its body.
const NUMBERS: &[&str] = &["deduce", "deduce, core", "effect", "induce, core"];

/// What is several rules today, by case and form.
const APART: &[(&str, &[&str])] = &[
    ("a keyword concluded", NOT_LIFTED),
    ("a text concluded", NOT_LIFTED),
    ("a boolean concluded", NOT_LIFTED),
    ("an entity concluded", NOT_LIFTED),
    ("a keyword read", NOT_LIFTED),
    ("a text read under `unless`", NOT_LIFTED),
    ("a text in a pattern", NOT_LIFTED),
    ("two variables tied", NOT_LIFTED),
    ("an order turned", EVERY),
    ("an order of two reads turned", EVERY),
    ("a number concluded", NUMBERS),
    ("a number read", NUMBERS),
];

/// The rule each `text` is, beside [`CLAIMS`].
fn rule(text: &str) -> Result<String> {
    let mut analyzer = Analyzer::new()?;
    let checked = check(&mut analyzer, &format!("{CLAIMS}\n{text}"));
    if let Some(refused) = checked.refusals().next() {
        return Err(anyhow!("{text}: {}", refused.message));
    }
    let rules: Vec<String> = checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this().to_string()),
            Step::Induce(rule) => Some(rule.this().to_string()),
            _ => None,
        })
        .collect();
    match rules.as_slice() {
        [rule] => Ok(rule.clone()),
        rules => Err(anyhow!("{text}: {} rules", rules.len())),
    }
}

/// Every spelling of a rule is one entity in every form, but where
/// [`APART`] says that it is several.
#[dialog_common::test]
fn it_stores_every_spelling_of_a_rule_as_one() -> Result<()> {
    let mut wrong = Vec::new();
    for (case, ways) in CASES {
        for (form, written) in FORMS {
            let mut entities = BTreeSet::new();
            for (value, premises) in *ways {
                for (text, _) in spellings(&written.replace("VALUE", value), premises) {
                    match rule(&text) {
                        Ok(rule) => {
                            entities.insert(rule);
                        }
                        Err(error) => wrong.push(format!("{case}, {form}: {error}")),
                    }
                }
            }
            let apart = APART
                .iter()
                .any(|(listed, forms)| listed == case && forms.contains(&form));
            match (entities.len(), apart) {
                (1, false) | (2.., true) => {}
                (1, true) => wrong.push(format!("{case}, {form}: one now, take it off the list")),
                (count, _) => wrong.push(format!("{case}, {form}: {count} entities")),
            }
        }
    }
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
    Ok(())
}
