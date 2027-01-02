//! An equality has two sides and no first one: `(?v = 1)` and `(1 = ?v)`
//! are one premise, so a rule holding either is one rule (#1435).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_corpus::Entity;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Checked, Error, Step};
use dialog_query::{DeductiveRule, InductiveRule};

#[path = "support/spellings.rs"]
mod spellings;
use spellings::spellings;

const CLAIMS: &str = "(concept :c/any :the xyz.c/any :as any)
    (concept :c/other :the xyz.c/other :as any)
    (concept :c/go :the xyz.c/go :as any)
    (concept :c/entity :the xyz.c/entity :as entity)
    (concept :c/natural :the xyz.c/natural :as natural)
    (concept :c/float :the xyz.c/float :as float)
    (concept :c/integer :the xyz.c/integer :as integer)
    (concept :c/r :the xyz.c/r :as {:m any})
    (concept :out/v :the xyz.out/v :as any)
    (concept :out/w :the xyz.out/w :as any)
    (concept :k/v :the xyz.k/v :as {:v any})";

/// Check `text` and tell `analyzer` it is on the branch, as a host does once
/// it is applied: a later document is read beside what it defines.
fn landed(analyzer: &mut Analyzer, text: &str) -> Checked {
    let checked = check(analyzer, text);
    analyzer.applied(&checked);
    checked
}

/// The rule `this`, whose stored body is `read` back as.
fn stored(this: Entity, read: Option<Entity>) -> String {
    match read {
        Some(read) if read == this => this.to_string(),
        read => format!("{this} is read back as {read:?}"),
    }
}

/// What `text` is refused with beside [`CLAIMS`], or the rules it is.
fn rules(text: &str) -> Result<Result<Vec<String>, Option<Error>>> {
    let mut analyzer = Analyzer::new()?;
    if let Some(refused) = landed(&mut analyzer, CLAIMS).refusals().next() {
        return Err(anyhow!("{}", refused.message));
    }
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Ok(Err(refused.refusal.clone()));
    }
    Ok(Ok(checked
        .steps()
        .iter()
        .filter_map(|step| match step {
            Step::Deduce(rule) => {
                let read = DeductiveRule::restore(&rule.stored()).map(|read| read.this());
                Some(stored(rule.this(), read.ok()))
            }
            Step::Induce(rule) => {
                let read = InductiveRule::restore(&rule.stored()).map(|read| read.this());
                Some(stored(rule.this(), read.ok()))
            }
            _ => None,
        })
        .collect()))
}

/// What a rule is written as, its premises at `%`.
const FORMS: [&str; 4] = [
    "(deduce {:when #{%} :assert #{(?t :out/v* ?v)}})",
    "(rule (deduce (?t :k/v* {:v ?v})) %)",
    "(rule (?t :c/go! ?o) @name :app/e % (assert (?t :out/v* ?v)))",
    "(induce {:when #{%} :assert #{(?t :out/v* ?v)}})",
];

/// Every spelling of a body with an equality, its sides either way round,
/// its premises in every order and its variables renamed, is one rule, in
/// each form a rule is written in.
#[dialog_common::test]
fn it_is_one_rule_whichever_side_is_written_first() -> Result<()> {
    let mut wrong = Vec::new();
    let mut asked = 0;
    for form in FORMS {
        for (read, one, other) in [
            ("(?t :c/any* ?v)", "?v", "1"),
            ("(?t :c/any* ?v)", "?v", "-1"),
            ("(?t :c/any* ?v)", "?v", "0.5"),
            ("(?t :c/any* ?v)", "?v", "\"a\""),
            ("(?t :c/any* ?v)", "?v", ":a"),
            ("(?t :c/any* ?v)", "?v", "true"),
            ("(?t :c/any* ?v)", "?v", "'foo/bar"),
            ("(?t :c/natural* ?v)", "?v", "1"),
            ("(?t :c/float* ?v)", "?v", "0.5"),
            ("(?t :c/integer* ?v)", "?v", "-1"),
            ("(?t :c/r* {:m ?v})", "?v", "1"),
            ("(?t :c/any* ?v) (?t :c/natural* ?w)", "?v", "?w"),
            ("(?t :c/any* ?v) (?t :c/other* ?w)", "?w", "[?v 1]"),
            ("(?t :c/any* ?v) (?t :c/other* ?w)", "?w", "{:a ?v}"),
            ("(?t :c/any* ?v) (?t :c/other* ?w)", "?w", "[1 2]"),
            ("(?t :c/any* ?v) (?t :c/other* ?w)", "?w", "{:a 1}"),
            ("(?t :c/any* ?v) (?s :c/any* ?w)", "?v", "?w"),
            ("(?t :c/any* ?v) (?t :c/other* (option ?w))", "?w", "1"),
            ("(?t :c/any* (integer ?v))", "?v", "1"),
            ("(?t :c/any* (text ?v))", "?v", "\"a\""),
            ("(?t :c/any* (symbol ?v))", "?v", "'foo/bar"),
            ("(?t :c/any* `(a ?v))", "?v", "'foo/bar"),
            ("(?t :c/any* ?v) (?s :c/any* ?t)", "?s", "?t"),
            ("(?t :c/any* ?v) (?t :c/entity* ?w)", "?w", "?t"),
            ("(?t :c/any* ?v) (?t :c/any* ?w)", "?w", "?t"),
            ("(?t :c/any* ?v) (?t :c/other* (option ?w))", "?w", "?v"),
        ] {
            for polarity in ["%", "(unless %)"] {
                let mut found = std::collections::BTreeMap::new();
                for tie in [format!("({one} = {other})"), format!("({other} = {one})")] {
                    let tie = polarity.replace('%', &tie);
                    for (text, _) in spellings(form, &[read, tie.as_str()]) {
                        asked += 1;
                        match rules(&text)? {
                            Ok(rules) if rules.len() == 1 => found.insert(rules[0].clone(), text),
                            answer => found.insert(format!("{answer:?}"), text),
                        };
                    }
                }
                if found.len() != 1
                    || found.keys().any(|rule| {
                        let named = ["deduce:1:", "induce:1:"];
                        !named.iter().any(|kind| rule.starts_with(kind)) || rule.contains(' ')
                    })
                {
                    wrong.push(format!(
                        "{form} {read} {polarity} {one} {other}: {found:#?}"
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong of {asked}:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

/// An equality written both ways in one rule is written twice, so the rule
/// is the one that holds it once.
#[dialog_common::test]
fn it_holds_an_equality_written_both_ways_once() -> Result<()> {
    for (one, other) in [("?v", "1"), ("?v", "?w"), ("?v", "\"a\"")] {
        let of = |ties: &str| {
            rules(&format!(
                "(rule (deduce (?t :out/v* ?v)) (?t :c/any* ?v) (?t :c/other* ?w) (?t :out/w* ?w) {ties})"
            ))
        };
        let once = of(&format!("(unless ({one} = {other}))"))?;
        let twice = of(&format!(
            "(unless ({one} = {other})) (unless ({other} = {one}))"
        ))?;
        assert!(matches!(&once, Ok(rules) if rules.len() == 1), "{once:?}");
        assert_eq!(once.ok(), twice.ok(), "{one} {other}");
    }
    Ok(())
}

/// A number is one number however it is spelled, on either side: `1` and
/// `1.0` make one rule, and `1.5` another (#1145).
#[dialog_common::test]
fn it_is_one_rule_however_a_number_is_spelled_on_either_side() -> Result<()> {
    for form in FORMS {
        for read in [
            "(?t :c/any* ?v)",
            "(?t :c/natural* ?v)",
            "(?t :c/float* ?v)",
        ] {
            for polarity in ["%", "(unless %)"] {
                let of = |tie: &str| {
                    let tie = polarity.replace('%', tie);
                    rules(&form.replace('%', &format!("{read} {tie}")))
                };
                let once = of("(?v = 1)")?;
                assert!(matches!(&once, Ok(rules) if rules.len() == 1), "{once:?}");
                for tie in ["(1 = ?v)", "(?v = 1.0)", "(1.0 = ?v)"] {
                    assert_eq!(
                        of(tie)?.ok(),
                        once.as_ref().ok().cloned(),
                        "{form} {read} {tie}"
                    );
                }
                if !read.contains("natural") {
                    let other = of("(1.5 = ?v)")?;
                    assert!(matches!(&other, Ok(rules) if rules.len() == 1), "{other:?}");
                    assert_ne!(other.ok(), once.ok(), "{form} {read}");
                }
            }
        }
    }
    Ok(())
}

/// What an equality compares still tells rules apart.
#[dialog_common::test]
fn it_tells_apart_rules_that_compare_other_things() -> Result<()> {
    let bodies = [
        "(?t :c/any* ?v) (?t :c/other* ?w) (?t :c/natural* ?n) (unless (?v = ?w))",
        "(?t :c/any* ?v) (?t :c/other* ?w) (?t :c/natural* ?n) (unless (?v = ?n))",
        "(?t :c/any* ?v) (?t :c/other* ?w) (?t :c/natural* ?n) (unless (?w = ?n))",
        "(?t :c/any* ?v) (?t :c/other* ?w) (?t :c/natural* ?n) (unless (?v = 1))",
        "(?t :c/any* ?v) (?t :c/other* ?w) (?t :c/natural* ?n) (unless (?w = 1))",
        "(?t :c/any* ?v) (?t :c/other* ?w) (?t :c/natural* ?n) (unless (?v = 2))",
        "(?t :c/any* ?v) (?t :c/other* ?w) (?t :c/natural* ?n) (?v = 1)",
        "(?t :c/any* ?v) (?t :c/other* ?w) (?t :c/natural* ?n) (?w = 1)",
    ];
    let mut found = std::collections::BTreeSet::new();
    for body in bodies {
        match rules(&format!("(rule (deduce (?t :out/v* [?v ?w ?n])) {body})"))? {
            Ok(rules) => found.extend(rules),
            Err(why) => panic!("{body}: {why:?}"),
        }
    }
    assert_eq!(found.len(), bodies.len(), "{found:?}");
    Ok(())
}
