//! The examples of the guide's chapter on macros
//! (`guide/src/metaprogramming.md`), each written here as it is there, in
//! the chapter's order, and what the chapter says of it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::{Analyzer, Error, Severity, Step};

#[path = "support/driven.rs"]
mod driven;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// Bob's list, from the chapter on definitions, and his second flag.
const LIST: &str = r#"
(concept :grocery/name :the demo.grocery/name :as text)
(concept :grocery/done :the demo.grocery/done :as boolean)
(concept :grocery/toggle :the demo.grocery/toggle :as {:item entity})
(concept :grocery/weekly :the demo.grocery/weekly :as boolean)
(concept :grocery/toggle-weekly :the demo.grocery/toggle-weekly :as {:item entity})
"#;

/// The effect Bob has, and the copy he makes of it.
const COPIED: &str = r#"
(rule (_ :grocery/toggle! {:item ?item})
  (?item :grocery/done ?done)
  (?done boolean-not ?flipped)
  (assert (?item :grocery/done ?flipped)))

(rule (_ :grocery/toggle-weekly! {:item ?item})
  (?item :grocery/weekly ?weekly)
  (?weekly boolean-not ?flipped)
  (assert (?item :grocery/weekly ?flipped)))
"#;

/// What a use with a text for its flag is told.
const PART: &str = r#"(app/toggle :grocery/toggle-weekly! "weekly"): "weekly": a flag is a relation's name, such as :grocery/weekly"#;

/// The line the chapter follows.
const LINE: &str = "(app/toggle :grocery/toggle-weekly! :grocery/weekly)";

/// A form kept in a note, and a rule that makes another form of it.
const NOTES: &str = r#"
(concept :note/form :the demo.note/form :as any)

(assert (note:1 :note/form `(app/toggle :grocery/toggle-weekly! :grocery/weekly)))

(concept :note/meaning :the demo.note/meaning :as any)

(rule (deduce (?note :note/meaning `(flip ?flag on ?command)))
  (?note :note/form `(app/toggle ?command ?flag)))
"#;

/// Bob's rule about syntax, and the name the chapter shows it stored under.
const TOGGLE: &str = r#"
(rule (deduce (?form :syntax-expansion* `(rule (_ ?command {:item ?item})
                                           (?item ?flag ?value)
                                           (?value boolean-not ?flipped)
                                           (assert (?item ?flag ?flipped)))))
  (?form :syntax-form `(app/toggle ?command ?flag)))
"#;
const TOGGLE_IS: &str = "deduce:1:4Buw6M1X1gG9JpCTnvw7bskBB2G3B9m76Fc9jgtzbUFp";

const TOGGLED: &str = r#"
(app/toggle :grocery/toggle! :grocery/done)
(app/toggle :grocery/toggle-weekly! :grocery/weekly)
"#;

/// Alice's flag, written with Bob's word.
const LOW: &str = r#"
(concept :grocery/low :the demo.grocery/low :as boolean)
(concept :grocery/toggle-low :the demo.grocery/toggle-low :as {:item entity})

(app/toggle :grocery/toggle-low! :grocery/low)
"#;

/// The error of a use with the wrong number of parts, and of a flag that is
/// a text.
const PARTS: &str = r#"
(rule (deduce (?form :syntax-error* {:at ?form :reason "app/toggle takes a command and a flag"}))
  (?form :syntax-form `(app/toggle ... _))
  (unless (?form :syntax-form `(app/toggle _ _))))
"#;
const NAMED: &str = r#"
(rule (deduce (?form :syntax-error* {:at ?flag :reason "a flag is a relation's name, such as :grocery/weekly"}))
  (?form :syntax-form `(app/toggle _ ?flag))
  (text ?flag))
"#;

/// Alice's mended rule, and its name.
const MENDED: &str = r#"
(rule (deduce (?form :syntax-expansion* `(rule (_ ?command {:item ?item})
                                           (?item ?flag (option ?value))
                                           ({:value ?value :default false} coalesce ?now)
                                           (?now boolean-not ?flipped)
                                           (assert (?item ?flag ?flipped)))))
  (?form :syntax-form `(app/toggle ?command ?flag)))
"#;
const MENDED_IS: &str = "deduce:1:6DJ37PNPnARrVWWMTitV9B7NgtUGpQBkL1tt2VzZnHzz";

/// The effect Bob's rule made of the weekly line, by the name the chapter
/// retracts it by.
const OLD_EFFECT: &str = "induce:1:8Y7ufaAGi2HuqhX31sKGWKAWSY8csq7QZccS2DFgyo1g";

/// A rule for the word whose effect differs visibly from Bob's: it sets the
/// flag of an item that has a name.
const SETS: &str = r#"
(rule (deduce (?form :syntax-expansion* `(rule (_ ?command {:item ?item})
                                           (?item :grocery/name _)
                                           (assert (?item ?flag true)))))
  (?form :syntax-form `(app/toggle ?command ?flag)))
"#;

/// Bob's second rule for the word: who flipped the flag.
const BY: &str = r#"
(concept :grocery/user :the demo.grocery/user :as entity)
(concept :grocery/by :the demo.grocery/by :as entity)

(rule (deduce (?form :syntax-expansion* `(rule (_ ?command {:item ?item})
                                           (app:grocery :grocery/user ?who :in :session)
                                           (assert (?item :grocery/by ?who)))))
  (?form :syntax-form `(app/toggle ?command ?flag)))
"#;

const BY_IS: &str = "deduce:1:J3iDVLRcpN5VEwsF896rsvdhiPkK49NFh9UmANo2UMe3";

/// The rules of the chapter's section on patterns.
const FLAG: &str = r#"
(rule (deduce (?form :syntax-expansion* `(app/toggle ?command ?flag)))
  (?form :syntax-form `(app/flag {:command ?command :flag ?flag})))
"#;

const NOTE: &str = r#"
(rule (deduce (?form :syntax-expansion* `(assert (?item :grocery/name ?name :grocery/note (option ?note)))))
  (?form :syntax-form `(app/item ?item ?name (option ?note)))
  (text ?name))
"#;

/// What `form` comes to by the rules of `written`, as text.
async fn made(written: &[&str], form: &str) -> Result<Vec<String>> {
    let expanded = driven::expanded(written, form).await??;
    Ok(expanded.forms.iter().map(ToString::to_string).collect())
}

/// The refusals of `text`, and the messages of its warnings.
async fn said(text: &str) -> Result<(Vec<Error>, Vec<String>)> {
    let checked = driven::check(&Analyzer::new()?, text).await?;
    let warnings = (checked.diagnostics().iter())
        .filter(|said| said.severity() == Severity::Warning)
        .map(|said| said.message.clone());
    let refused = checked.refusals().filter_map(|said| said.refusal.clone());
    Ok((refused.collect(), warnings.collect()))
}

/// The entities of the effects `text` defines, and of its rules about syntax.
async fn defined(text: &str) -> Result<(Vec<String>, Vec<String>)> {
    let checked = driven::check(&Analyzer::new()?, text).await?;
    assert_eq!(checked.refusals().count(), 0, "{text}");
    let (mut effects, mut rules) = (Vec::new(), Vec::new());
    for step in checked.steps() {
        match step {
            Step::Induce(rule) => effects.push(rule.this().to_string()),
            Step::Syntax(rule) => rules.push(rule.entity().to_string()),
            _ => {}
        }
    }
    effects.sort();
    Ok((effects, rules))
}

/// The rows a document answers, sorted, and how many warnings it has.
async fn run(notebook: &mut Notebook, text: &str) -> Result<(Vec<String>, usize)> {
    let (mut rows, said) = notebook.submit(text).await?;
    rows.sort();
    Ok((rows, said.len()))
}

/// One idea, written twice: before any rule, nothing says what the line is.
#[dialog_common::test]
async fn it_refuses_the_line_before_a_rule_says_what_it_is() -> Result<()> {
    let (refused, _) = said(&format!("{LIST} {LINE}")).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Unknown(form)] if form == LINE),
        "{refused:?}"
    );
    Ok(())
}

/// A form is a value: it is kept as the value of a fact, a pattern with
/// blanks reads it, and an ordinary rule makes another form of its parts.
#[dialog_common::test]
async fn it_keeps_a_form_and_makes_another_of_its_parts() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    run(&mut notebook, NOTES).await?;
    let kept = "(note:1 :note/form '(app/toggle :grocery/toggle-weekly! :grocery/weekly))";
    let read = "(select (?note :note/form `(app/toggle ?command ?flag)))";
    assert_eq!(run(&mut notebook, read).await?.0, [kept]);
    // A pattern accounts for every part.
    let short = "(select (?note :note/form `(app/toggle ?command)))";
    assert_eq!(run(&mut notebook, short).await?.0, Vec::<String>::new());
    assert_eq!(
        run(&mut notebook, "(select (?note :note/meaning ?meaning))")
            .await?
            .0,
        ["(note:1 :note/meaning '(flip :grocery/weekly on :grocery/toggle-weekly!))"]
    );
    Ok(())
}

/// One line, step by step: the line comes to the effect, whose own
/// variables carry a tag of the use.
#[dialog_common::test]
async fn it_expands_the_line_to_the_effect() -> Result<()> {
    let shown = driven::one(
        r#"
(rule (_ :grocery/toggle-weekly! {:item ?item})
  (?item :grocery/weekly ?value)
  (?value boolean-not ?flipped)
  (assert (?item :grocery/weekly ?flipped)))"#,
    )
    .to_string();
    let made = made(&[TOGGLE], LINE).await?;
    let [made] = made.as_slice() else {
        panic!("one expansion: {made:?}");
    };
    let (before, _) = made.split_once("})").context("a trigger")?;
    let (_, tag) = before.split_once("?item-").context("a tagged variable")?;
    // The tag the chapter shows the start of.
    assert!(tag.starts_with("73f9"), "{tag}");
    assert_eq!(made.replace(&format!("-{tag}"), ""), shown);
    Ok(())
}

/// The two lines define the two effects Bob copied by hand, and no others,
/// and his rule is stored under the name the chapter shows.
#[dialog_common::test]
async fn it_defines_the_effects_written_by_hand() -> Result<()> {
    let (by_hand, _) = defined(&format!("{LIST} {COPIED}")).await?;
    assert_eq!(by_hand.len(), 2);
    let (effects, rules) = defined(&format!("{LIST} {TOGGLE} {TOGGLED}")).await?;
    assert_eq!(effects, by_hand);
    assert_eq!(rules, [TOGGLE_IS]);
    Ok(())
}

/// `into` pulls `from`: what `from` committed arrives as a peer's data.
async fn pull(into: &mut Notebook, from: &Notebook) -> Result<()> {
    into.branch
        .set_upstream(&from.branch)
        .perform(&into.operator)
        .await?;
    into.branch
        .pull(dialog_repository::Download::MinimalRanges)
        .perform(&into.operator)
        .await?;
    Ok(())
}

/// On Alice's laptop: after a pull, a text with no rule in it uses Bob's
/// word with names of its own.
#[dialog_common::test]
async fn it_expands_a_line_by_a_rule_that_was_pulled() -> Result<()> {
    let (mut bob, mut alice) = Notebook::open_two().await?;
    run(&mut bob, &format!("{LIST} {TOGGLE} {TOGGLED}")).await?;
    // Without the rule nothing says what her line is.
    let refused = run(&mut alice, LOW).await.expect_err("no rule yet");
    assert!(
        format!("{refused:#}")
            .contains("nothing says what (app/toggle :grocery/toggle-low! :grocery/low) is"),
        "{refused:#}"
    );
    pull(&mut alice, &bob).await?;
    assert_eq!(run(&mut alice, LOW).await?.1, 0);
    run(&mut alice, "(assert (item:2 :grocery/low false))").await?;
    run(&mut alice, "(:grocery/toggle-low! {:item item:2})").await?;
    assert_eq!(
        run(&mut alice, "(select (?item :grocery/low ?low))")
            .await?
            .0,
        ["(item:2 :grocery/low true)"]
    );
    Ok(())
}

/// A use that does not fit: with no rule for it, a use with a part missing
/// is only unknown. With Bob's rules it is refused in his words, at the form
/// or at the part, and a use that fits is not.
#[dialog_common::test]
async fn it_refuses_a_use_that_does_not_fit_in_the_authors_words() -> Result<()> {
    let short = "(app/toggle :grocery/toggle-low!)";
    let (refused, _) = said(&format!("{LIST} {TOGGLE} {short}")).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Unknown(..)]),
        "{refused:?}"
    );

    let rules = format!("{LIST} {TOGGLE} {PARTS} {NAMED}");
    let (refused, _) = said(&format!("{rules} {short}")).await?;
    let told = format!("{short}: app/toggle takes a command and a flag");
    assert!(
        matches!(refused.as_slice(), [Error::Refused(why)] if *why == told),
        "{refused:?}"
    );

    let long = "(app/toggle :grocery/toggle-weekly! :grocery/weekly :loud)";
    let (refused, _) = said(&format!("{rules} {long}")).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(why)] if why.ends_with("a command and a flag")),
        "{refused:?}"
    );

    let text = r#"(app/toggle :grocery/toggle-weekly! "weekly")"#;
    let (refused, _) = said(&format!("{rules} {text}")).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(why)] if why == PART),
        "{refused:?}"
    );

    assert_eq!(
        said(&format!("{rules} {TOGGLED}")).await?,
        (Vec::new(), Vec::new())
    );

    // A command without its `!` passes the rules, and the effect it comes to
    // reads two stored relations and no command, and writes one of them.
    let plain = "(app/toggle :grocery/toggle-weekly :grocery/weekly)";
    let (refused, warned) = said(&format!("{rules} {plain}")).await?;
    assert_eq!(refused, Vec::new());
    assert!(
        matches!(warned.as_slice(), [said] if said.contains(dialog_notation::REFIRES)),
        "{warned:?}"
    );
    Ok(())
}

/// The weekly flag of each item, after `taps` of the weekly checkbox.
async fn weekly(notebook: &mut Notebook, taps: &[&str]) -> Result<Vec<String>> {
    for item in taps {
        let tap = format!("(:grocery/toggle-weekly! {{:item {item}}})");
        run(notebook, &tap).await?;
    }
    let select = format!("{LIST} (select (?item :grocery/weekly ?weekly))");
    Ok(run(notebook, &select).await?.0)
}

/// The tap that does nothing, and its mending. An item with no weekly flag
/// is left alone by Bob's rule. Alice's rule beside his is warned of at each
/// line, by both names. With his retracted, the lines expand by hers alone,
/// the tap marks the eggs, and Bob's replica has the same after a pull.
#[dialog_common::test]
async fn it_mends_the_rule_by_a_new_one_and_a_retraction() -> Result<()> {
    let (mut alice, mut bob) = Notebook::open_two().await?;
    run(&mut alice, &format!("{LIST} {TOGGLE} {TOGGLED}")).await?;
    run(
        &mut alice,
        r#"(assert (item:2 :grocery/name "Eggs" :grocery/done false))"#,
    )
    .await?;
    assert_eq!(weekly(&mut alice, &["item:2"]).await?, Vec::<String>::new());

    let (_, said) = alice.submit(&format!("{LIST} {MENDED} {TOGGLED}")).await?;
    assert_eq!(said.len(), 2, "{said:?}");
    let short = |name: &str| format!("`syntax-expansion*#{}`", &name[9..15]);
    for warned in &said {
        assert!(
            warned.message.contains(&format!(
                "the rules {} and {} conclude different forms of it, and every one of them is compiled",
                short(TOGGLE_IS),
                short(MENDED_IS)
            )),
            "{}",
            warned.message
        );
    }

    run(&mut alice, &format!("(uninstall {TOGGLE_IS})")).await?;
    assert_eq!(run(&mut alice, &format!("{LIST} {TOGGLED}")).await?.1, 0);
    let marked = ["(item:2 :grocery/weekly true)"];
    assert_eq!(weekly(&mut alice, &["item:2"]).await?, marked);

    pull(&mut bob, &alice).await?;
    assert_eq!(run(&mut bob, &format!("{LIST} {TOGGLED}")).await?.1, 0);
    assert_eq!(
        weekly(&mut bob, &["item:2"]).await?,
        ["(item:2 :grocery/weekly false)"]
    );

    // The effect the old rule made is retracted by its name, and the
    // mended one goes on alone.
    run(&mut alice, &format!("(uninstall {OLD_EFFECT})")).await?;
    assert_eq!(
        weekly(&mut alice, &["item:2"]).await?,
        ["(item:2 :grocery/weekly false)"]
    );
    assert_eq!(weekly(&mut alice, &["item:2"]).await?, marked);
    Ok(())
}

/// The effect a rule made of a line stays when the rule is retracted: it
/// is the weekly effect Bob copied by hand, and a tap still runs it beside
/// what the line means now, until it is retracted by its name.
#[dialog_common::test]
async fn it_keeps_an_effect_that_a_retracted_rule_made() -> Result<()> {
    let (by_hand, _) = defined(&format!("{LIST} {COPIED}")).await?;
    assert!(
        by_hand.iter().any(|effect| effect == OLD_EFFECT),
        "{by_hand:?}"
    );

    let mut notebook = Notebook::open().await?;
    run(&mut notebook, &format!("{LIST} {TOGGLE} {LINE}")).await?;
    run(
        &mut notebook,
        r#"(assert (item:1 :grocery/name "Oat milk" :grocery/weekly true))"#,
    )
    .await?;
    run(&mut notebook, &format!("{LIST} {SETS}")).await?;
    run(&mut notebook, &format!("(uninstall {TOGGLE_IS})")).await?;
    assert_eq!(run(&mut notebook, &format!("{LIST} {LINE}")).await?.1, 0);
    // The line means "set" now, and the old effect still flips.
    assert_eq!(
        weekly(&mut notebook, &["item:1"]).await?,
        ["(item:1 :grocery/weekly false)"]
    );
    run(&mut notebook, &format!("(uninstall {OLD_EFFECT})")).await?;
    assert_eq!(
        weekly(&mut notebook, &["item:1", "item:1"]).await?,
        ["(item:1 :grocery/weekly true)"]
    );
    Ok(())
}

/// When both are meant: a second rule for the word is warned of, the fact
/// the warning spells out approves the two, and each toggle then also says
/// who flipped the flag, by the name its author claims.
#[dialog_common::test]
async fn it_approves_two_rules_that_are_both_meant() -> Result<()> {
    let mut bob = Notebook::open().await?;
    run(&mut bob, &format!("{LIST} {MENDED} {TOGGLED}")).await?;
    let (_, said) = bob.submit(&format!("{BY} {TOGGLED}")).await?;
    assert_eq!(said.len(), 2, "{said:?}");
    let (_, approval) = (said[0].message)
        .split_once("`(assert (deduce:")
        .context("the fact to write")?;
    let (approval, _) = approval.split_once('`').context("its end")?;
    let approval = format!("(assert (deduce:{approval}");
    assert_eq!(
        approval,
        format!("(assert ({MENDED_IS} :syntax-approved-with* {BY_IS}))")
    );
    run(&mut bob, &approval).await?;
    assert_eq!(run(&mut bob, &format!("{LIST} {TOGGLED}")).await?.1, 0);

    // A text that claims neither name of the second rule uses the word.
    run(
        &mut bob,
        "(concept :grocery/user :the demo.grocery/user :as entity)
         (assert (app:grocery :grocery/user person:bob :in :session))",
    )
    .await?;
    run(
        &mut bob,
        r#"(assert (item:2 :grocery/name "Eggs" :grocery/done false))"#,
    )
    .await?;
    run(&mut bob, "(:grocery/toggle! {:item item:2})").await?;
    let by =
        "(concept :grocery/by :the demo.grocery/by :as entity) (select (?item :grocery/by ?who))";
    assert_eq!(
        run(&mut bob, by).await?.0,
        ["(item:2 :grocery/by person:bob)"]
    );
    let done = format!("{LIST} (select (?item :grocery/done ?done))");
    assert_eq!(
        run(&mut bob, &done).await?.0,
        ["(item:2 :grocery/done true)"]
    );
    Ok(())
}

/// Whose word it is: a rule for a word of Dialog's own, one with no
/// namespace, is refused where it is written.
#[dialog_common::test]
async fn it_refuses_a_rule_for_a_word_of_dialogs() -> Result<()> {
    for word in ["effect", "toggle", "dialog/toggle"] {
        let rule = TOGGLE.replace("app/toggle", word);
        let (refused, _) = said(&format!("{LIST} {rule}")).await?;
        assert!(
            matches!(refused.as_slice(), [Error::Refused(why)] if why.contains("Dialog-DB's own")),
            "{word}: {refused:?}"
        );
    }
    Ok(())
}

/// Patterns: a struct pattern names the keys a use has to have, a use that
/// leaves one out is refused by the key's name, and a variable that only
/// the conclusion names, once, is refused where the rule is written.
#[dialog_common::test]
async fn it_reads_a_struct_by_its_keys() -> Result<()> {
    let whole = "(app/flag {:command :grocery/toggle-weekly! :flag :grocery/weekly})";
    // The same effect as the line gives, but for the tag of the use.
    let untagged = |made: Vec<String>| -> Result<String> {
        let [made] = made.as_slice() else {
            anyhow::bail!("one expansion: {made:?}");
        };
        let (_, tag) = made.split_once("?item-").context("a tagged variable")?;
        let (tag, _) = tag.split_once('}').context("the end of the trigger")?;
        Ok(made.replace(&format!("-{tag}"), ""))
    };
    assert_eq!(
        untagged(made(&[TOGGLE, FLAG], whole).await?)?,
        untagged(made(&[TOGGLE], LINE).await?)?
    );

    let lacking = "(app/flag {:command :grocery/toggle-weekly!})";
    let refused = driven::expanded(&[TOGGLE, FLAG], lacking).await?;
    assert!(
        matches!(&refused, Err(Error::Lacking(_, key)) if key == "`:flag`"),
        "{refused:?}"
    );

    // One key too many is named, with the record that takes it, and each
    // spelling of that record does.
    let beyond = "(app/flag {:command :grocery/toggle-weekly! :flag :grocery/weekly :note 1})";
    let refused = driven::expanded(&[TOGGLE, FLAG], beyond).await?;
    let Err(Error::Beyond(_, keys, wider)) = &refused else {
        anyhow::bail!("taken, or refused otherwise: {refused:?}");
    };
    assert_eq!(keys, "`:note`");
    assert!(
        wider.starts_with('{') && wider.ends_with(" ...}"),
        "{wider}"
    );
    for rest in ["...", "... _", "... ?rest"] {
        let wide = FLAG.replace(":flag ?flag}", &format!(":flag ?flag {rest}}}"));
        assert_ne!(wide, FLAG, "the pattern of the chapter");
        for used in [whole, beyond] {
            assert_eq!(
                untagged(made(&[TOGGLE, &wide], used).await?)?,
                untagged(made(&[TOGGLE], LINE).await?)?,
                "{rest}: {used}"
            );
        }
    }

    // The last part may be left out, and what kind of value a part is a
    // premise says.
    let milk = "(item:milk :grocery/name \"Milk\")";
    for (used, expected) in [
        (
            "(app/item item:milk \"Milk\" \"oat\")",
            format!("(assert #{{{milk} (item:milk :grocery/note \"oat\")}})"),
        ),
        (
            "(app/item item:milk \"Milk\")",
            format!("(assert #{{{milk}}})"),
        ),
    ] {
        assert_eq!(made(&[NOTE], used).await?, [expected], "{used}");
    }
    let refused = driven::expanded(&[NOTE], "(app/item item:milk 3)").await?;
    assert!(matches!(&refused, Err(Error::Unknown(_))), "{refused:?}");

    let once = TOGGLE.replace(
        "(assert (?item ?flag ?flipped))",
        "(assert (?item ?flag ?flipt))",
    );
    let (refused, _) = said(&format!("{LIST} {once}")).await?;
    assert!(
        matches!(refused.as_slice(), [Error::Refused(why)] if why.contains(" once, and no part of its pattern is ")),
        "{refused:?}"
    );
    Ok(())
}

/// A use of another shape, with no word of the author's about it, is told the
/// shape: in the text of the rule, and by a session that reads the rule from
/// the store. A word the store's rules take is not said to be undefined.
#[dialog_common::test]
async fn it_tells_a_use_of_another_shape_the_shape() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    let short = "(app/toggle :grocery/toggle!)";
    for text in [format!("{LIST} {TOGGLE} {short}"), short.to_string()] {
        let (branch, operator) = (&notebook.branch, &notebook.operator);
        let checked = dialog_notation::check_on(&Analyzer::new()?, branch, &text, operator).await?;
        let refused: Vec<_> = checked.refusals().collect();
        let [refused] = refused.as_slice() else {
            anyhow::bail!("{refused:?}");
        };
        assert!(
            matches!(&refused.refusal, Some(Error::Unknown(said)) if said == short),
            "{refused:?}"
        );
        assert_eq!(
            refused.message,
            format!("nothing says what {short} is: it is written `(app/toggle _ _)`")
        );
        let span = refused.span.context("said where it is written")?;
        assert_eq!(span.text(&text), Some(short));
        run(&mut notebook, &format!("{LIST} {TOGGLE}")).await?;
    }
    Ok(())
}
