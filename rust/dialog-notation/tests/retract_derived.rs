//! Retracting what a rule derives: the retract takes the stored fact, and
//! the report says where there is none, `Did::NotStored`.

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Value};
use dialog_notation::apply::{DocumentReport, Writer};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Did, apply, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::{Branch, Retractions};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;

const CLAIMS: &str = r#"(concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/loud :the xyz.todo/loud :as text)
    (assert (todo:1 :todo/title "A"))"#;
const RULE: &str = "(rule (deduce (?t :todo/loud ?x)) (?t :todo/title ?x))";

/// `text` applied, and what its forms did with facts ([`facts`]): `+` for one
/// asserted, `-` for one taken, `0` for one not stored, `~` for one stored
/// that is not the last.
async fn did<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    env: &E,
    text: &str,
) -> Result<String> {
    let checked = check(analyzer, text);
    let applied = apply(analyzer, branch, &checked, env).await?;
    Ok(facts(&applied.report))
}

/// What each form of `report` did with facts, in order.
fn facts(report: &DocumentReport) -> String {
    report
        .forms
        .iter()
        .flat_map(|form| &form.did)
        .flat_map(|did| match did {
            Did::Asserted(facts) => vec!['+'; facts.with.len()],
            Did::Retracted(facts) => vec!['-'; facts.with.len()],
            Did::NotStored(facts) => vec!['0'; facts.with.len()],
            Did::NotLast(facts) => vec!['~'; facts.with.len()],
            _ => Vec::new(),
        })
        .collect()
}

/// What `:todo/loud` reads as.
async fn loud<E: Writer>(analyzer: &mut Analyzer, branch: &Branch, env: &E) -> Result<Vec<String>> {
    let checked = check(analyzer, "(select (?t :todo/loud ?x))");
    let applied = apply(analyzer, branch, &checked, env).await?;
    let mut rows: Vec<String> = Vec::new();
    for form in applied.answers.forms {
        rows.extend(form.answered?.iter().map(ToString::to_string));
    }
    rows.sort();
    Ok(rows)
}

/// The retracts of #1137: of a fact only a rule derives, nothing is taken,
/// it is said, no revision is made and the fact is still read; of a stored
/// one beside a derived one, the stored one is taken.
async fn says_what_was_stored<E: Writer>(branch: &Branch, env: &E) -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    did(&mut analyzer, branch, env, &format!("{CLAIMS} {RULE}")).await?;
    let derived = r#"(todo:1 :todo/loud "A")"#;
    for retract in [
        r#"(retract (todo:1 :todo/loud "A"))"#,
        "(retract (todo:1 :todo/loud _))",
        "(retract (_ :todo/loud _))",
    ] {
        let before = branch.revision();
        assert_eq!(
            did(&mut analyzer, branch, env, retract).await?,
            "0",
            "{retract}"
        );
        assert_eq!(branch.revision(), before, "{retract}: nothing is written");
        assert_eq!(
            loud(&mut analyzer, branch, env).await?,
            [derived],
            "{retract}"
        );
    }
    for (stored, retract) in [
        (
            r#"(todo:1 :todo/loud "S")"#,
            r#"(retract (todo:1 :todo/loud "S"))"#,
        ),
        (
            r#"(todo:1 :todo/loud "S")"#,
            "(retract (todo:1 :todo/loud _))",
        ),
        // Stored and derived alike: the stored one is taken.
        (derived, r#"(retract (todo:1 :todo/loud "A"))"#),
    ] {
        did(&mut analyzer, branch, env, &format!("(assert {stored})")).await?;
        let said = did(&mut analyzer, branch, env, retract).await?;
        assert_eq!(said.matches('-').count(), 1, "{retract}: {said}");
        assert_eq!(
            loud(&mut analyzer, branch, env).await?,
            [derived],
            "{retract}"
        );
    }
    // Of two that name one fact, the first takes it.
    for (text, expected) in [
        (r#"(assert (todo:2 :todo/loud "B"))"#, "+"),
        (
            r#"(retract (todo:2 :todo/loud "B")) (retract (todo:2 :todo/loud "B"))"#,
            "-0",
        ),
    ] {
        assert_eq!(
            did(&mut analyzer, branch, env, text).await?,
            expected,
            "{text}"
        );
    }
    Ok(())
}

/// Of a relation of several values a retraction through the plain name takes
/// the last alone, and each form is told what it did itself: one that names
/// an earlier value takes nothing and is said to name one that is not the
/// last, and the one that takes the value is said to, in any order.
async fn says_which_took_the_value<E: Writer>(branch: &Branch, env: &E) -> Result<()> {
    let mut analyzer = Analyzer::new()?;
    let claim = "(concept :todo/tag :the xyz.todo/tag :as text)";
    did(&mut analyzer, branch, env, claim).await?;
    let retract = |name: &str, tag: &str| format!(r#"(retract (todo:9 {name} "{tag}"))"#);
    let (a, b) = (retract(":todo/tag", "a"), retract(":todo/tag", "b"));
    let (any_a, any_b) = (retract(":todo/tag*", "a"), retract(":todo/tag*", "b"));
    for (text, expected) in [
        (format!("{a} {any_a}"), "~-"),
        (format!("{a} {any_a} {a}"), "~-~"),
        (format!("{b} {a}"), "-~"),
        (format!("{a} {b} {a}"), "~-~"),
        (format!("{b} {a} {b}"), "-~0"),
        (format!("{any_b} {a} {b}"), "0~-"),
        (format!("{a} {a}"), "~~"),
    ] {
        for tag in ["a", "b"] {
            let anew = format!(
                r#"(retract (todo:9 :todo/tag* "{tag}")) (assert (todo:9 :todo/tag* "{tag}"))"#
            );
            did(&mut analyzer, branch, env, &anew).await?;
        }
        let said = did(&mut analyzer, branch, env, &text).await?;
        assert_eq!(said, expected, "{text}");
    }
    // Two one document added stand equal: the last is the one a read elects,
    // by its value, whichever is written last.
    let order = |tag: &str| Value::String(tag.into()).tiebreak();
    let (first, last) = match order("a") < order("b") {
        true => ("a", "b"),
        false => ("b", "a"),
    };
    for (one, two) in [("a", "b"), ("b", "a")] {
        for (retracted, expected) in [([first, last, first], "~-~"), ([last, first, last], "-~0")] {
            let both = format!(
                r#"(assert (todo:8 :todo/tag* "{one}")) (assert (todo:8 :todo/tag* "{two}"))"#
            );
            assert_eq!(did(&mut analyzer, branch, env, &both).await?, "++");
            let text = retracted.map(|tag| format!(r#"(retract (todo:8 :todo/tag "{tag}"))"#));
            let text = text.join(" ");
            let said = did(&mut analyzer, branch, env, &text).await?;
            assert_eq!(said, expected, "{both}, {text}");
        }
    }
    // One another took the place of is gone, and no retraction took it.
    let kept = r#"(assert (todo:7 :todo/tag "a"))"#;
    did(&mut analyzer, branch, env, kept).await?;
    let another = r#"(assert (todo:7 :todo/tag "b"))"#;
    did(&mut analyzer, branch, env, another).await?;
    let text = r#"(retract (todo:7 :todo/tag "b")) (retract (todo:7 :todo/tag "a"))"#;
    assert_eq!(did(&mut analyzer, branch, env, text).await?, "-0");
    // Two stored numbers read as 4, and a retraction of 4 takes the last,
    // however often the document says it.
    let claims = "(concept :todo/score :the xyz.todo/score :as integer)
        (concept :todo/stored :the xyz.todo/score :as any)
        (assert (todo:9 :todo/stored* 4.3))";
    did(&mut analyzer, branch, env, claims).await?;
    let another = "(assert (todo:9 :todo/stored* 4.7))";
    did(&mut analyzer, branch, env, another).await?;
    let four = "(retract (todo:9 :todo/score 4))";
    let text = format!("{four} {four} {four}");
    assert_eq!(did(&mut analyzer, branch, env, &text).await?, "-00");
    // One that reads as 4 is stored before a 7: it is told by what it reads as.
    for number in ["4.3", "7"] {
        let assert = format!("(assert (todo:9 :todo/stored* {number}))");
        did(&mut analyzer, branch, env, &assert).await?;
    }
    let text = format!("{four} (retract (todo:9 :todo/score 5))");
    let before = branch.revision();
    assert_eq!(did(&mut analyzer, branch, env, &text).await?, "~0");
    assert_eq!(branch.revision(), before, "nothing is written");
    // So is one stored as that very number, of whatever type it is stored as.
    for (item, number) in [("todo:10", "4"), ("todo:11", "4.0")] {
        for number in [number, "7"] {
            let assert = format!("(assert ({item} :todo/stored* {number}))");
            did(&mut analyzer, branch, env, &assert).await?;
        }
        let four = format!("(retract ({item} :todo/score 4))");
        let before = branch.revision();
        assert_eq!(
            did(&mut analyzer, branch, env, &four).await?,
            "~",
            "{number}"
        );
        assert_eq!(branch.revision(), before, "{number}: nothing is written");
        let text = format!("(retract ({item} :todo/score 7)) {four}");
        assert_eq!(
            did(&mut analyzer, branch, env, &text).await?,
            "-~",
            "{number}"
        );
    }
    Ok(())
}

/// An effect takes the last value too: a 4 stored before a 7 stays, though a
/// retraction of it is of the integer and it is stored as another type.
#[dialog_common::test]
async fn an_effect_leaves_a_number_that_is_not_the_last() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let env = &operator;
    for text in [
        "(concept :todo/score :the xyz.todo/score :as integer)
         (concept :todo/stored :the xyz.todo/score :as any)
         (concept :todo/drop :the xyz.todo/drop :as integer)
         (rule (?t :todo/drop ?n) @name :todo/dropping
           (retract (?t :todo/score ?n)) (retract (?t :todo/drop ?n)))",
        "(assert (todo:1 :todo/stored* 4))",
        "(assert (todo:1 :todo/stored* 7))",
        "(assert (todo:1 :todo/drop 4))",
    ] {
        did(&mut analyzer, &branch, env, text).await?;
    }
    // Both are there, and the 7 is the last.
    let text = "(retract (todo:1 :todo/score 7)) (retract (todo:1 :todo/score 4))";
    assert_eq!(did(&mut analyzer, &branch, env, text).await?, "-~");
    for text in [
        "(assert (todo:2 :todo/stored* 7))",
        "(assert (todo:2 :todo/stored* 4))",
        "(assert (todo:2 :todo/drop 4))",
    ] {
        did(&mut analyzer, &branch, env, text).await?;
    }
    let text = "(retract (todo:2 :todo/score 4)) (retract (todo:2 :todo/score 7))";
    assert_eq!(did(&mut analyzer, &branch, env, text).await?, "0-");
    Ok(())
}

#[dialog_common::test]
async fn it_says_which_retraction_took_the_value() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    says_which_took_the_value(&branch, &operator).await
}

/// On the filesystem provider, the native one; the web runs the volatile
/// one's, `it_says_which_retraction_took_the_value`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_says_which_retraction_took_the_value_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    says_which_took_the_value(&branch, &operator).await
}

#[dialog_common::test]
async fn it_says_what_was_stored_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    says_what_was_stored(&branch, &operator).await
}

/// On the filesystem provider, the native one; the web runs the volatile
/// one's, `it_says_what_was_stored_on_a_volatile_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_says_what_was_stored_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = filesystem::branch(root.path()).await?;
    says_what_was_stored(&branch, &operator).await
}

/// Staged through a stack, a retract is told by the layer it names: one of
/// the primary finds nothing where `session:a` holds the fact, and one of
/// `session:a` takes it. The report is told once the transaction has
/// committed.
#[dialog_common::test]
async fn it_looks_in_the_layer_the_retract_names() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let env = &operator;
    did(&mut analyzer, &branch, env, CLAIMS).await?;
    let stack = branch.stack().perform(env).await?;
    // Of two the text writes into the layer itself, the last is by its value.
    let order = |text: &str| Value::String(text.into()).tiebreak();
    let (first, last) = match order("S") < order("T") {
        true => ("S", "T"),
        false => ("T", "S"),
    };
    let two = |word: &str, name: &str, [one, two]: [&str; 2]| {
        [one, two]
            .map(|loud| format!(r#"({word} (todo:6 :todo/{name} "{loud}" :in session:a))"#))
            .join(" ")
    };
    for (text, expected) in [
        (two("assert", "loud*", ["S", "T"]).as_str(), "++"),
        (two("retract", "loud", [last, first]).as_str(), "-~"),
        (two("assert", "loud*", ["S", "T"]).as_str(), "++"),
        (two("retract", "loud", [first, last]).as_str(), "~-"),
        (r#"(assert (todo:1 :todo/loud "S" :in session:a))"#, "+"),
        (r#"(retract (todo:1 :todo/loud "S"))"#, "0"),
        // It reads the primary alone, and names no fact there.
        ("(retract (todo:1 :todo/loud _))", ""),
        (r#"(retract (todo:1 :todo/loud "S" :in session:a))"#, "-"),
        (r#"(retract (todo:1 :todo/loud "S" :in session:a))"#, "0"),
        // It finds what an earlier text wrote beneath, which it hides, and not
        // what its own writes there, nor what is in another session layer.
        (r#"(assert (todo:1 :todo/loud "P"))"#, "+"),
        (r#"(retract (todo:1 :todo/loud "P" :in session:a))"#, "-"),
        (
            r#"(assert (todo:1 :todo/loud "Q")) (retract (todo:1 :todo/loud "Q" :in session:a))"#,
            "+0",
        ),
        (
            r#"(assert (todo:1 :todo/loud "B" :in session:b))
               (retract (todo:1 :todo/loud "B" :in session:a))"#,
            "+0",
        ),
        (r#"(retract (todo:1 :todo/loud "B" :in session:a))"#, "0"),
        (r#"(retract (todo:1 :todo/loud "B" :in session:b))"#, "-"),
        // Of two a session layer holds, the last is the later one.
        (r#"(assert (todo:5 :todo/loud* "S" :in session:a))"#, "+"),
        (r#"(assert (todo:5 :todo/loud* "T" :in session:a))"#, "+"),
        (r#"(retract (todo:5 :todo/loud "S" :in session:a))"#, "~"),
        (r#"(retract (todo:5 :todo/loud "T" :in session:a))"#, "-"),
        (r#"(retract (todo:5 :todo/loud "S" :in session:a))"#, "-"),
    ] {
        let checked = check(&analyzer, text);
        let refused: Vec<_> = checked.refusals().map(|refused| &refused.message).collect();
        assert!(refused.is_empty(), "{text}: {refused:?}");
        let retractions = Retractions::new();
        let (transaction, mut report) =
            stage(stack.transaction(), &analyzer, &checked, env).await?;
        transaction
            .tell(&retractions)
            .commit()
            .publish()
            .perform(env)
            .await?;
        analyzer.applied(&checked);
        report.told(retractions.take());
        assert_eq!(facts(&report), expected, "{text}");
    }
    Ok(())
}

/// A retraction is told by what its text found, whatever the text asserts and
/// wherever: a fact there is taken once, though it stands after.
#[dialog_common::test]
async fn it_reads_what_the_text_found() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let env = &operator;
    did(&mut analyzer, &branch, env, CLAIMS).await?;
    for (text, expected) in [
        (
            r#"(retract (todo:3 :todo/title "x")) (assert (todo:3 :todo/title "x"))
               (retract (todo:3 :todo/title "x"))"#,
            "0+0",
        ),
        // `todo:1` is titled "A" by the setup.
        (
            r#"(retract (todo:1 :todo/title "A")) (assert (todo:1 :todo/title "A"))
               (retract (todo:1 :todo/title "A"))"#,
            "-+0",
        ),
    ] {
        assert_eq!(
            did(&mut analyzer, &branch, env, text).await?,
            expected,
            "{text}"
        );
    }
    // Also where a rule derives the relation.
    let rule = "(rule (deduce (?t :todo/title ?x)) (?t :todo/loud ?x))";
    for (setup, stored, new) in [("", "A", "B"), (rule, "C", "D")] {
        let held = format!(r#"{setup} (assert (todo:1 :todo/title "{stored}"))"#);
        did(&mut analyzer, &branch, env, &held).await?;
        let text = format!(
            r#"(assert (todo:1 :todo/title "{new}")) (retract (todo:1 :todo/title "{stored}"))"#
        );
        assert_eq!(
            did(&mut analyzer, &branch, env, &text).await?,
            "+-",
            "{text}"
        );
    }
    Ok(())
}

/// A peer's rule, which this session's check never read, derives the fact:
/// the report tells it as it tells the session's own.
#[dialog_common::test]
async fn it_says_so_of_what_a_peers_rule_derives() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let env = &operator;
    let mut author = Analyzer::new()?;
    did(&mut author, &branch, env, &format!("{CLAIMS} {RULE}")).await?;
    let mut changes = Changes::new();
    dialog_corpus::Update::record(
        &mut changes,
        "xyz.todo/title".parse()?,
        "todo:9".parse()?,
        Value::String("P".into()),
        Cardinality::One,
    );
    dialog_repository::helpers::arrive(&branch, env, changes).await?;
    branch.refresh(env).await?;
    let mut fresh = Analyzer::new()?;
    did(&mut fresh, &branch, env, CLAIMS).await?;
    let retract = r#"(retract (todo:9 :todo/loud "P"))"#;
    assert_eq!(did(&mut fresh, &branch, env, retract).await?, "0");
    assert_eq!(loud(&mut fresh, &branch, env).await?.len(), 2);
    Ok(())
}

/// A retraction of a part of a record takes nothing, and says which record is
/// there. It is said of a relation of one value, whose cell the commit reads,
/// and of no value that is another altogether.
#[dialog_common::test]
async fn it_says_which_record_holds_more_than_the_one_retracted() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut analyzer = Analyzer::new()?;
    let stored = r#"(concept :todo/any :the xyz.todo/any :as any)
        (concept :todo/card :the xyz.todo/card :as {:a text :b (option text)})
        (assert (todo:1 :todo/any {:a "x" :n 1}))
        (assert (todo:1 :todo/card {:a "y" :b "z"}))"#;
    did(&mut analyzer, &branch, &operator, stored).await?;
    for (retract, larger) in [
        (r#"(todo:1 :todo/any {:a "x"})"#, Some(r#"{:a "x" :n 1}"#)),
        (
            r#"(todo:1 :todo/card {:a "y"})"#,
            Some(r#"{:a "y" :b "z"}"#),
        ),
        (r#"(todo:1 :todo/any {:a "y"})"#, None),
        (r#"(todo:1 :todo/any {:a "x" :n 1 :m 2})"#, None),
        (r#"(todo:1 :todo/any "x")"#, None),
        (r#"(todo:2 :todo/any {:a "x"})"#, None),
    ] {
        let checked = check(&analyzer, &format!("(retract {retract})"));
        let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
        assert_eq!(facts(&applied.report), "0", "{retract}");
        let said: Vec<&str> = (applied.diagnostics.iter())
            .map(|said| said.message.as_str())
            .collect();
        match larger {
            Some(larger) => assert!(
                matches!(said.as_slice(), [said]
                    if said.starts_with("nothing is retracted") && said.contains(larger)),
                "{retract}: {said:?}"
            ),
            None => assert!(said.is_empty(), "{retract}: {said:?}"),
        }
    }
    // The whole of it is taken, and nothing is said.
    let checked = check(&analyzer, r#"(retract (todo:1 :todo/any {:a "x" :n 1}))"#);
    let applied = apply(&mut analyzer, &branch, &checked, &operator).await?;
    assert_eq!(facts(&applied.report), "-");
    assert!(applied.diagnostics.is_empty());
    Ok(())
}
