//! The examples of the guide's chapter on macros
//! (`guide/src/metaprogramming.md`), each written here as it is there, and
//! what the chapter says of it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::{Analyzer, Error, Severity, Step};

#[path = "support/driven.rs"]
mod driven;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Bob's list, from the chapter on definitions, and his second flag.
const LIST: &str = r#"
(claim (:grocery/name text) :demo.grocery/name)
(claim (:grocery/done boolean) :demo.grocery/done)
(claim (:grocery/toggle {:item entity}) :demo.grocery/toggle)
(claim (:grocery/weekly boolean) :demo.grocery/weekly)
(claim (:grocery/toggle-weekly {:item entity}) :demo.grocery/toggle-weekly)
"#;

/// The effect Bob has, and the copy he makes of it.
const COPIED: &str = r#"
(effect (_ :grocery/toggle! {:item ?item}) @name :demo.grocery/flip
  (?item :grocery/done ?done)
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(effect (_ :grocery/toggle-weekly! {:item ?item})
  (?item :grocery/weekly ?weekly)
  (?weekly boolean-not ?flipped)
  (assert (?item :grocery/weekly ?flipped)))
"#;

const TOGGLE: &str = r#"
(concept (?form :syntax-expansion* `(effect (_ ?command {:item ?item})
                                      (?item ?flag ?value)
                                      (?value boolean-not ?flipped)
                                      (assert (?item ?flag ?flipped))))
  (?form :syntax-form `(app/toggle ?command ?flag)))
"#;

const TOGGLED: &str = r#"
(app/toggle :grocery/toggle! :grocery/done @name :demo.grocery/flip)
(app/toggle :grocery/toggle-weekly! :grocery/weekly)
"#;

const GREET: &str = r#"
(claim (:app/greeting text) :demo.app/greeting)

(concept (?form :syntax-expansion* `(assert (?who :app/greeting ?text)))
  (?form :syntax-form `(app/greet ?who ?text)))
"#;

const GREET_AS: &str = r#"
(concept (?form :syntax-expansion* `(assert (?who ?relation ?text)))
  (?form :syntax-form `(app/greet-as ?relation ?who ?text)))
"#;

const PERSON: &str = r#"
(claim (:app/name text) :demo.app/name)
(claim (:app/nick (option text)) :demo.app/nick)

(concept (?form :syntax-expansion* `(assert (?who :app/name ?name :app/nick (option ?nick))))
  (?form :syntax-form `(app/person ?who {:name ?name :nick (option ?nick)})))
"#;

const FRIEND: &str = r#"
(concept (?form :syntax-expansion* `(app/person ?who {:name ?name :nick (option ?nick)}))
  (?form :syntax-form `(app/friend ?who {:name ?name :nick (option ?nick)})))
"#;

const NUMBER: &str = r#"
(concept (?form :syntax-error* {:at ?text :reason "a greeting is text, not a number"})
  (?form :syntax-form `(app/greet ?who ?text))
  (integer ?text))
"#;

const TAGGED: &str = r#"
(claim (:todo/tag keyword) :demo.todo/tag)

(concept (?form :syntax-expansion* `(assert (?t :todo/tag ?k)))
  (?form :syntax-form `(app/tagged ?t ?k))
  (unless (?form :syntax-form `(app/tagged ?any :urgent))))
"#;

const MEMO: &str = r#"
(claim (:memo/text text) :demo.memo/text)

(concept (?form :syntax-expansion* `(concept (?t ?name ?x) (?t :memo/text ?x)))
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
        format!("{MEMO} (app/memo-kind :memo/kind)"),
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

    let unclaimed = GREET.replace("(claim (:app/greeting text) :demo.app/greeting)", "");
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

/// The entities of the effects `text` defines.
async fn effects(text: &str) -> Result<Vec<String>> {
    let checked = driven::check(&Analyzer::new()?, text).await?;
    assert_eq!(checked.refusals().count(), 0, "{text}");
    let induced = checked.steps().into_iter().filter_map(|step| match step {
        Step::Induce(rule) => Some(rule.this().to_string()),
        _ => None,
    });
    let mut induced: Vec<String> = induced.collect();
    induced.sort();
    Ok(induced)
}

/// Before the rule, nothing says what Bob's line is. With it, the line comes
/// to the effect the chapter shows, whose own variables it shows by the names
/// the rule gives them.
#[dialog_common::test]
async fn it_expands_a_toggle_to_its_effect() -> Result<()> {
    let line = "(app/toggle :grocery/toggle-weekly! :grocery/weekly)";
    let (refused, _) = said(&format!("{LIST} {line}")).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Unknown(..)]),
        "{refused:?}"
    );

    let shown = driven::one(
        r#"
(effect (_ :grocery/toggle-weekly! {:item ?item})
  (?item :grocery/weekly ?value)
  (?value boolean-not ?flipped)
  (assert (?item :grocery/weekly ?flipped)))"#,
    )
    .to_string();
    let made = made(&[TOGGLE], line).await?;
    let [made] = made.as_slice() else {
        panic!("one expansion: {made:?}");
    };
    // A variable of the expansion's own is `?item-`, and a tag of the use.
    let (before, _) = made.split_once("})").expect("a trigger");
    let (_, tag) = before.split_once("?item-").expect("a renamed variable");
    assert_eq!(made.replace(&format!("-{tag}"), ""), shown);
    Ok(())
}

/// The two lines define the two effects Bob wrote by hand, and no others.
#[dialog_common::test]
async fn it_defines_the_effects_written_by_hand() -> Result<()> {
    let by_hand = effects(&format!("{LIST} {COPIED}")).await?;
    assert_eq!(by_hand.len(), 2);
    assert_eq!(
        effects(&format!("{LIST} {TOGGLE} {TOGGLED}")).await?,
        by_hand
    );
    Ok(())
}

/// A tap flips a flag an item has, and does nothing for an item that was on
/// the list before there was the flag, by the copy and by the rule alike.
#[dialog_common::test]
async fn it_flips_a_flag_only_where_there_is_one() -> Result<()> {
    for written in [COPIED.to_string(), format!("{TOGGLE} {TOGGLED}")] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(&format!("{LIST} {written}")).await?;
        notebook
            .submit(
                r#"
(assert (item:2 :grocery/name "Eggs" :grocery/done false))
(assert (item:3 :grocery/name "Bread" :grocery/weekly false))"#,
            )
            .await?;
        for tap in [
            "(:grocery/toggle! {:item item:2})",
            "(:grocery/toggle-weekly! {:item item:2})",
            "(:grocery/toggle-weekly! {:item item:3})",
        ] {
            notebook.submit(tap).await?;
        }
        let done = notebook.submit("(select (?item :grocery/done ?done))");
        assert_eq!(done.await?.0, ["(item:2 :grocery/done true)"]);
        let weekly = notebook.submit("(select (?item :grocery/weekly ?weekly))");
        assert_eq!(weekly.await?.0, ["(item:3 :grocery/weekly true)"]);
    }
    Ok(())
}
