//! A rule that concludes a number written out has one name and one stored
//! definition, however the number is written and wherever it stands (#1045).
//! The type a conclusion says is its claim's: a relation claimed `any` gives
//! none, and its number is stored bare, as a premise over one reads it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Result, anyhow};
use dialog_corpus::{Cardinality, Changes, Statement as _, Update as _};
use dialog_notation::{Analyzer, Step, compiler::check};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{DeductiveRule, Value};
use dialog_repository::helpers::arrive;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const READ: &str = "(concept :s/n :the xyz.s/n :as natural)";
const FACT: &str = "(assert (p:1 :s/n 7))";

/// The claims, with `:d/a` of the type `kind`.
fn claims(kind: &str) -> String {
    format!("{READ} (concept :d/a :the xyz.d/a :as {kind})")
}

/// The spellings of the one rule that concludes `number` of what has a `:s/n`.
fn spellings(number: &str) -> [String; 3] {
    [
        format!("(rule (deduce (?p :d/a {number})) (?p :s/n _))"),
        format!("(deduce {{:assert #{{(?p :d/a {number})}} :when #{{(?p :s/n _)}}}})"),
        format!("(rule (deduce (?p :d/a ?h)) (?p :s/n _) (?h = {number}))"),
    ]
}

/// The rule `text` is, under `claims`.
fn rule(claims: &str, text: &str) -> Result<DeductiveRule> {
    let checked = check(&Analyzer::new()?, &format!("{claims} {text}"));
    if let Some(refused) = checked.refusals().next() {
        return Err(anyhow!("{text}: {}", refused.message));
    }
    checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Deduce(rule) => Some(rule.rule.clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow!("{text}: no rule"))
}

/// What `(select (?p :d/a ?x))` answers, no rule set aside.
async fn answers(notebook: &mut Notebook) -> Result<Vec<String>> {
    let (rows, diagnostics) = notebook.submit("(select (?p :d/a ?x))").await?;
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
    Ok(rows)
}

#[dialog_common::test]
fn it_names_a_rule_alike_however_its_number_is_written() -> Result<()> {
    for (whole, float) in [("1", "1.0"), ("16777216", "16777216.0"), ("-3", "-3.0")] {
        let texts = [spellings(whole), spellings(float)].concat();
        let first = rule(&claims("any"), &texts[0])?;
        for text in &texts {
            let other = rule(&claims("any"), text)?;
            assert_eq!(other.this(), first.this(), "{text}");
            assert_eq!(other.stored(), first.stored(), "{text}");
        }
    }
    // A fraction is another number, and a claim that types its number is
    // another rule.
    let bare = rule(&claims("any"), &spellings("1")[0])?;
    assert_ne!(
        rule(&claims("any"), &spellings("1.5")[0])?.this(),
        bare.this()
    );
    assert_ne!(
        rule(&claims("natural"), &spellings("1")[0])?.this(),
        bare.this()
    );
    Ok(())
}

#[dialog_common::test]
async fn it_answers_one_number_in_either_order_of_saving() -> Result<()> {
    let texts = [spellings("1"), spellings("1.0")].concat();
    let mut answered = None;
    for first in &texts {
        for second in &texts {
            let mut notebook = Notebook::open().await?;
            for document in [&claims("any"), FACT, first, second] {
                notebook.submit(document).await?;
            }
            let rows = answers(&mut notebook).await?;
            assert_eq!(rows.len(), 1, "{first} {second}: {rows:?}");
            assert_eq!(
                answered.get_or_insert_with(|| rows.clone()),
                &rows,
                "{first} {second}"
            );
        }
    }
    Ok(())
}

/// A rule a build before this one stored, its number typed by its spelling,
/// `(natural 1)` or `(float 1)`: those bytes are what a claim of that type
/// gives the rule.
#[dialog_common::test]
async fn it_goes_on_answering_a_rule_stored_under_a_type() -> Result<()> {
    for kind in ["natural", "float"] {
        for saved in [None, Some("1"), Some("1.0")] {
            let mut notebook = Notebook::open().await?;
            for document in [&claims("any"), FACT] {
                notebook.submit(document).await?;
            }
            let held = rule(&claims(kind), &spellings("1")[0])?;
            let mut changes = Changes::new();
            held.assert(&mut changes);
            arrive(&notebook.branch, &notebook.operator, changes).await?;
            notebook.branch.refresh(&notebook.operator).await?;
            assert_eq!(answers(&mut notebook).await?.len(), 1, "{kind}");
            if let Some(number) = saved {
                notebook.submit(&spellings(number)[0]).await?;
                assert_eq!(answers(&mut notebook).await?.len(), 1, "{kind} {number}");
            }
        }
    }
    Ok(())
}

/// A rule as 0.5.0 stored it, format 3, its conclusion of no type and its
/// number tied to it: upgraded, it is the rule written anew. It names the layer
/// its premise reads, as the claim here does.
#[dialog_common::test]
async fn it_names_a_rule_of_an_earlier_release_as_one_written_anew() -> Result<()> {
    #[derive(serde::Serialize)]
    struct Envelope {
        format: u64,
        rule: DeductiveRuleDescriptor,
    }
    for number in [serde_json::json!(1), serde_json::json!(1.0)] {
        let mut notebook = Notebook::open().await?;
        for document in [&claims("any"), FACT] {
            notebook.submit(document).await?;
        }
        let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "a": { "the": "xyz.d/a" } } },
            "when": [
                {
                    "assert": { "with": { "n": {
                        "the": "xyz.s/n", "as": "natural:", "in": "memory:"
                    } } },
                    "where": { "this": { "?": { "name": "this" } }, "n": { "?": {} } }
                },
                { "assert": "==", "where": { "this": { "?": { "name": "a" } }, "is": number } }
            ]
        }))?;
        let body = serde_ipld_dagcbor::to_vec(&Envelope {
            format: 3,
            rule: descriptor,
        })?;
        let mut changes = Changes::new();
        changes.associate(
            dialog_query::rule::statement::source_attr(),
            "rule:earlier".parse()?,
            Value::Bytes(body),
            Cardinality::Many,
        );
        changes.associate(
            "dialog.rule/derives".parse()?,
            "rule:earlier".parse()?,
            Value::Entity("on:xyz.d/a".parse()?),
            Cardinality::Many,
        );
        arrive(&notebook.branch, &notebook.operator, changes).await?;
        notebook.branch.refresh(&notebook.operator).await?;
        let upgraded = notebook
            .branch
            .migrate()
            .perform(&notebook.operator)
            .await?
            .rules;
        let anew = rule(&claims("any"), &spellings("1")[0])?;
        assert_eq!(
            upgraded.reinstalled,
            [("rule:earlier".parse()?, anew.this())],
            "{number}: {upgraded:?}"
        );
        assert_eq!(answers(&mut notebook).await?.len(), 1, "{number}");
    }
    Ok(())
}

/// On a circle of rules a relation claimed `any` holds a number beside a text,
/// each of which it answers, whichever rule is saved first.
#[dialog_common::test]
async fn it_answers_a_number_beside_a_text_on_a_circle() -> Result<()> {
    let circle = [
        "(rule (deduce (?p :d/a* 1)) (?p :s/n _))",
        "(rule (deduce (?p :d/a* \"one\")) (?p :s/n _))",
        "(rule (deduce (?p :d/b* ?x)) (?p :d/a* ?x))",
        "(rule (deduce (?p :d/a* ?x)) (?p :d/b* ?x))",
    ];
    let claims = format!("{} (concept :d/b :the xyz.d/b :as any)", claims("any"));
    for first in 0..circle.len() {
        for reversed in [false, true] {
            let mut rules = circle;
            rules.rotate_left(first);
            if reversed {
                rules.reverse();
            }
            let mut notebook = Notebook::open().await?;
            for document in [&claims, FACT] {
                notebook.submit(document).await?;
            }
            for rule in rules {
                notebook.submit(rule).await?;
            }
            for relation in ["a", "b"] {
                let (mut rows, diagnostics) = notebook
                    .submit(&format!("(select (?p :d/{relation}* ?x))"))
                    .await?;
                assert!(diagnostics.is_empty(), "{rules:?}: {diagnostics:?}");
                rows.sort();
                let expected = [
                    format!("(p:1 :d/{relation}* \"one\")"),
                    format!("(p:1 :d/{relation}* 1)"),
                ];
                assert_eq!(rows, expected, "{rules:?}");
            }
        }
    }
    Ok(())
}
