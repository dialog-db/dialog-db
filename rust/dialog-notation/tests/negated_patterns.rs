//! A rule takes no value apart under `unless`. It is refused where it says
//! so, with what to write in its place, and that is taken and answers.

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

const CONCEPTS: &str = r#"(concept :n/name :the xyz.n/name :as text)
(concept :n/shop :the xyz.n/shop :as {:name text})
(concept :n/any :the xyz.n/any :as any)
(concept :n/new :the xyz.n/new :as boolean)"#;

/// Each way a rule is written, with its premise under `unless` at `%`.
const RULES: &[&str] = &[
    "(rule (deduce (?i :n/new true)) (?i :n/name ?n) %)",
    "(rule (?i :n/name ?n) % (assert (?i :n/new true)))",
    "(deduce {:when #{(?i :n/name ?n) %} :assert #{(?i :n/new true)}})",
];

/// A premise, the fact in it that is refused, and what to write in its place;
/// nothing where it takes a rule of its own. A record does, also one whose
/// members are all known: the fact reads every record that has them, where
/// `(?shop = {:name "Corner"})` is only the one that has no other.
const REFUSED: &[(&str, &str, Option<&str>)] = &[
    (
        r#"(unless (?i :n/shop {:name "Corner"}))"#,
        r#"(?i :n/shop {:name "Corner"})"#,
        None,
    ),
    (
        "(unless (?i :n/shop {:name ?n}))",
        "(?i :n/shop {:name ?n})",
        None,
    ),
    // A backtick before the record says nothing more.
    (
        r#"(unless (?i :n/shop `{:name "Corner"}))"#,
        r#"(?i :n/shop `{:name "Corner"})"#,
        None,
    ),
    (
        "(unless (?i :n/shop `{:name _}))",
        "(?i :n/shop `{:name _})",
        None,
    ),
    (
        "(unless (?i :n/any [1 ?n]))",
        "(?i :n/any [1 ?n])",
        Some("(?any = [1 ?n]) (unless (?i :n/any ?any))"),
    ),
    (
        "(unless (?i :n/shop {:name _}))",
        "(?i :n/shop {:name _})",
        None,
    ),
    ("(unless (?i :n/any [1 _]))", "(?i :n/any [1 _])", None),
    ("(unless (?i :n/any [1 ?m]))", "(?i :n/any [1 ?m])", None),
];

/// A command read with no subject is refused as the same one read with `_`,
/// and what the refusal says to write is taken.
#[dialog_common::test]
fn it_refuses_a_pattern_of_a_command_with_or_without_a_subject() -> Result<()> {
    let command = "(concept :n/greet :the xyz.n/greet :as {:to text})";
    let rule = |premise: &str| {
        format!("{command} (rule (deduce (?i :n/new true)) (?i :n/name ?n) {premise})")
    };
    let instead = "a rule of its own";
    let mut told = Vec::new();
    for fact in ["(:n/greet! {:to ?n})", "(_ :n/greet! {:to ?n})"] {
        let mut found = refusals(&rule(&format!("(unless {fact})")))?;
        assert_eq!(found.len(), 1, "{found:?}");
        let (error, at) = found.remove(0);
        assert_eq!(at, fact);
        assert!(
            matches!(&error, Error::NegatedPattern(_, said) if said.contains(instead)),
            "{error:?}"
        );
        told.push(error);
    }
    assert_eq!(told[0], told[1]);
    Ok(())
}

/// What a document of `text` is refused for, each with the text it is at.
fn refusals(text: &str) -> Result<Vec<(Error, String)>> {
    let mut analyzer = Analyzer::new()?;
    let concepts = check(&analyzer, CONCEPTS);
    assert_eq!(concepts.refusals().next(), None);
    analyzer.applied(&concepts);
    let checked = check(&analyzer, text);
    let refusals = checked.refusals().filter_map(|diagnostic| {
        let span = diagnostic.span?;
        let at = text.get(span.start.column as usize..span.end.column as usize)?;
        Some((diagnostic.refusal.clone()?, at.to_string()))
    });
    Ok(refusals.collect())
}

#[dialog_common::test]
fn it_refuses_a_pattern_under_unless_by_what_was_written() -> Result<()> {
    let mut wrong = Vec::new();
    for rule in RULES {
        for (premise, fact, instead) in REFUSED {
            let text = rule.replace('%', premise);
            let found = refusals(&text)?;
            let says = |said: &str| match instead {
                Some(instead) => said.contains(&format!("`{instead}`")),
                None => said.contains("a rule of its own"),
            };
            if !matches!(&found[..], [(Error::NegatedPattern(shown, said), at)]
                if shown == premise && at == fact && says(said))
            {
                wrong.push(format!("{text}: {found:?}"));
            }
            if let Some(instead) = instead {
                let text = rule.replace('%', instead);
                let found = refusals(&text)?;
                if !found.is_empty() {
                    wrong.push(format!("{text}: {found:?}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    Ok(())
}

/// A value named first is the whole record, so one with more members is not
/// left out. A rule of its own, which the refusal says to write, reads each
/// record that has the member.
#[dialog_common::test]
async fn it_answers_what_the_refusal_says_to_write() -> Result<()> {
    let facts = r#"(assert (i:1 :n/name "milk"))
        (assert (i:1 :n/any {:name "Corner"}))
        (assert (i:2 :n/name "bread"))
        (assert (i:2 :n/any {:name "Market"}))
        (assert (i:3 :n/name "tea"))
        (assert (i:4 :n/name "salt"))
        (assert (i:4 :n/any {:name "Corner" :floor 2}))"#;
    for (rules, new) in [
        (
            r#"(rule (deduce (?i :n/new true)) (?i :n/name _)
                 (?shop = {:name "Corner"}) (unless (?i :n/any ?shop)))"#,
            &[
                "(i:2 :n/new true)",
                "(i:3 :n/new true)",
                "(i:4 :n/new true)",
            ][..],
        ),
        (
            r#"(concept :n/found :the xyz.n/found :as boolean)
               (rule (deduce (?i :n/found true)) (?i :n/any {:name "Corner"}))
               (rule (deduce (?i :n/new true)) (?i :n/name _)
                 (unless (?i :n/found true)))"#,
            &["(i:2 :n/new true)", "(i:3 :n/new true)"][..],
        ),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CONCEPTS).await?;
        notebook.submit(rules).await?;
        notebook.submit(facts).await?;
        let mut found = notebook.submit("(select (?i :n/new ?new))").await?.0;
        found.sort();
        assert_eq!(found, new, "{rules}");
    }
    Ok(())
}
