//! The examples of the guide's chapter on macros
//! (`guide/src/metaprogramming.md`), each written here as it is there, and
//! what the chapter says of it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Severity};

#[path = "support/driven.rs"]
mod driven;

const GREET: &str = r#"
(claim :app/greeting :the demo.app/greeting :as text)

(assert (?form :syntax-expansion* `(assert (?who :app/greeting ?text)))
  (?form :syntax-form `(app/greet ?who ?text)))
"#;

const GREET_AS: &str = r#"
(assert (?form :syntax-expansion* `(assert (?who ?relation ?text)))
  (?form :syntax-form `(app/greet-as ?relation ?who ?text)))
"#;

const PERSON: &str = r#"
(claim :app/name :the demo.app/name :as text)
(claim :app/nick :the demo.app/nick :as (option text))

(assert (?form :syntax-expansion* `(assert (?who :app/name ?name :app/nick (option ?nick))))
  (?form :syntax-form `(app/person ?who {:name ?name :nick (option ?nick)})))
"#;

const FRIEND: &str = r#"
(assert (?form :syntax-expansion* `(app/person ?who {:name ?name :nick (option ?nick)}))
  (?form :syntax-form `(app/friend ?who {:name ?name :nick (option ?nick)})))
"#;

const NUMBER: &str = r#"
(assert (?form :syntax-error* {:at ?text :reason "a greeting is text, not a number"})
  (?form :syntax-form `(app/greet ?who ?text))
  (integer ?text))
"#;

const TAGGED: &str = r#"
(claim :todo/tag :the demo.todo/tag :as keyword)

(assert (?form :syntax-expansion* `(assert (?t :todo/tag ?k)))
  (?form :syntax-form `(app/tagged ?t ?k))
  (unless (?form :syntax-form `(app/tagged ?any :urgent))))
"#;

const MEMO: &str = r#"
(claim :memo/text :the demo.memo/text :as text)

(assert (?form :syntax-expansion* `(assert (?t ?name ?x) (?t :memo/text ?x)))
  (?form :syntax-form `(app/memo-kind ?name)))
"#;

/// What `form` comes to by the rules of `written`, as text.
async fn made(written: &[&str], form: &str) -> Result<Vec<String>> {
    let rules: Vec<&str> = written.to_vec();
    let expanded = driven::expanded(&rules, form).await??;
    Ok(expanded.forms.iter().map(ToString::to_string).collect())
}

/// The refusals of `text`, and how many warnings stand beside them.
async fn said(text: &str) -> Result<(Vec<Error>, usize)> {
    let checked = driven::check(&Analyzer::new()?, text).await?;
    let warnings = (checked.diagnostics().iter())
        .filter(|said| said.severity() == Severity::Warning)
        .count();
    let refused = checked.refusals().filter_map(|said| said.refusal.clone());
    Ok((refused.collect(), warnings))
}

/// Each text of the chapter with a use of what it defines is taken with
/// nothing said.
#[dialog_common::test]
async fn it_takes_every_example() -> Result<()> {
    for text in [
        format!("{GREET} (app/greet person:ada \"Hello\")"),
        format!("{GREET} {GREET_AS} (app/greet-as :app/greeting person:ada \"Hello\")"),
        format!("{PERSON} (app/person person:bob {{:name \"Bob\"}})"),
        format!("{PERSON} {FRIEND} (app/friend person:bob {{:name \"Bob\" :nick \"B\"}})"),
        format!("{GREET} {NUMBER} (app/greet person:ada \"Hello\")"),
        format!("{TAGGED} (app/tagged todo:1 :later)"),
        format!(
            "{MEMO} (claim :memo/kind :the demo.memo/kind :as text) (app/memo-kind :memo/kind)"
        ),
    ] {
        assert_eq!(said(&text).await?, (Vec::new(), 0), "{text}");
    }
    Ok(())
}

/// What the chapter shows as Out, and what it says of a part left out.
#[dialog_common::test]
async fn it_expands_as_the_chapter_shows() -> Result<()> {
    assert_eq!(
        made(&[GREET], r#"(app/greet person:ada "Hello")"#).await?,
        [r#"(assert (person:ada :app/greeting "Hello"))"#]
    );
    let bob = r#"(assert #{(person:bob :app/name "Bob")})"#;
    assert_eq!(
        made(&[PERSON], r#"(app/person person:bob {:name "Bob"})"#).await?,
        [bob]
    );
    assert_eq!(
        made(
            &[PERSON, FRIEND],
            r#"(app/friend person:bob {:name "Bob"})"#
        )
        .await?,
        [bob]
    );
    Ok(())
}

/// What the chapter says is refused: a use with a part no pattern accounts
/// for, a greeting that is a number, a use that leaves out a key it needs, and
/// a name in what a rule writes that its author claims nowhere.
#[dialog_common::test]
async fn it_refuses_what_the_chapter_says_is_refused() -> Result<()> {
    let loud = format!("{GREET} (app/greet person:ada \"Hello\" :loud)");
    let (refused, _) = said(&loud).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Unknown(..)]),
        "{refused:?}"
    );

    let number = format!("{GREET} {NUMBER} (app/greet person:ada 4)");
    let (refused, _) = said(&number).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(why)] if why.contains("not a number")),
        "{refused:?}"
    );

    let nameless = format!("{PERSON} (app/person person:bob {{:nick \"B\"}})");
    let (refused, _) = said(&nameless).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Lacking(..)]),
        "{refused:?}"
    );

    let unclaimed = GREET.replace("(claim :app/greeting :the demo.app/greeting :as text)", "");
    let (refused, _) = said(&unclaimed).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Unclaimed(name)] if name == ":app/greeting"),
        "{refused:?}"
    );
    Ok(())
}

/// Two rules that expand one form differently are both kept, with a warning.
#[dialog_common::test]
async fn it_warns_of_two_rules_for_one_form() -> Result<()> {
    let second = GREET_AS
        .replace("app/greet-as ?relation", "app/greet")
        .replace("?who ?relation ?text", "?who :app/greeting \"Hi\"")
        .replace("(app/greet ?who ?text)", "(app/greet ?who _)");
    let text = format!("{GREET} {second} (app/greet person:ada \"Hello\")");
    let (refused, warnings) = said(&text).await?;
    assert_eq!(
        (refused.as_slice(), warnings),
        ([].as_slice(), 1),
        "{second}"
    );
    Ok(())
}
