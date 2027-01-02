//! What must not hold may be an entry of a keyed collection, at a key that is
//! written or at any, `(unless (?x :m/e* {_ 3}))` (#1515).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, ApplyError, Error, Step};
use dialog_repository::{CommitError, Download, RuleError};

#[path = "support/asking.rs"]
mod asking;
use asking::asking;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "
    (concept :m/b :the xyz.m/b :as natural)
    (concept :m/e :the xyz.m.e :as {keyword any})
    (concept :m/i :the xyz.m.i :as {position entity})
    (concept :o/x :the xyz.o/x :as natural)";

const FACTS: &str = r#"
    (assert (c:1 :m/b* 1)) (assert (c:2 :m/b* 1)) (assert (c:3 :m/b* 1)) (assert (c:4 :m/b* 1))
    (assert (c:1 :m/e* {:a 3})) (assert (c:1 :m/e* {:b 4}))
    (assert (c:2 :m/e* {:a 4})) (assert (c:2 :m/e* {:c 1}))
    (assert (c:3 :m/e* {:z "t"}))"#;

/// The ways to say that `(?x :m/b* ?v)` holds and `absent` does not, each
/// with the select that reads what it comes to.
fn ways(absent: &str) -> [(String, String); 5] {
    let body = format!("(?x :m/b* ?v) (unless {absent})");
    let read = || "(?x :o/x* ?v)".to_string();
    [
        (String::new(), asking(&body)),
        (
            format!(
                "(concept :k/c :the xyz.k/c :as {{:v any}}) (rule (deduce (?x :k/c* {{:v ?v}})) {body})"
            ),
            "(?x :k/c* {:v ?v})".into(),
        ),
        (format!("(rule (deduce (?x :o/x* ?v)) {body})"), read()),
        (
            format!("(induce {{:when #{{{body}}} :assert #{{(?x :o/x* ?v)}}}})"),
            read(),
        ),
        (
            format!("(rule {body} (unless (?x :o/x* ?v)) (assert (?x :o/x* ?v)))"),
            read(),
        ),
    ]
}

/// The subjects `select` answers of.
async fn subjects(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (rows, _) = notebook.submit(select).await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.trim_start_matches(['(', '[']).split([' ', ']']).next())
        .map(str::to_string)
        .collect())
}

/// Each way leaves out the subjects that hold such an entry, and no other.
#[dialog_common::test]
async fn it_leaves_out_what_holds_an_entry_at_any_key() -> Result<()> {
    for (absent, left) in [
        ("(?x :m/e* {_ 3})", &["c:2", "c:3", "c:4"][..]),
        ("(?x :m/e* {_ _})", &["c:4"]),
        ("(?x :m/e* {_ (text _)})", &["c:1", "c:2", "c:4"]),
        ("(?x :m/e* {_ ?v})", &["c:1", "c:3", "c:4"]),
        ("(?x :m/e* {:a 3})", &["c:2", "c:3", "c:4"]),
        ("(?x :m/e* {:a _})", &["c:3", "c:4"]),
        ("(?x :m/i* {_ _})", &["c:1", "c:2", "c:3", "c:4"]),
        ("(_ :m/e* {_ 3})", &[]),
        ("(_ :m/e* {_ 5})", &["c:1", "c:2", "c:3", "c:4"]),
    ] {
        for (rule, select) in ways(absent) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(&format!("{CLAIMS} {rule}")).await?;
            notebook.submit(FACTS).await?;
            let found = subjects(&mut notebook, &select).await?;
            assert_eq!(found, left, "{absent}: {rule} {select}");
        }
    }
    Ok(())
}

/// A second read of the collection, one that must hold or another that must
/// not, has a key of its own.
#[dialog_common::test]
async fn it_reads_each_entry_at_a_key_of_its_own() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(FACTS).await?;
    for (select, left) in [
        // `c:1` holds a 4 beside its 3, under another key.
        (
            "(query (deduce (my:row :my/row* [?x])) (?x :m/e* {_ 4}) (unless (?x :m/e* {_ 3})))",
            &["c:2"][..],
        ),
        (
            "(query (deduce (my:row :my/row* [?x])) (?x :m/b* _) (unless (?x :m/e* {_ 3})) (unless (?x :m/e* {_ 1})))",
            &["c:3", "c:4"],
        ),
    ] {
        assert_eq!(subjects(&mut notebook, select).await?, left, "{select}");
    }
    Ok(())
}

/// A deduction answers by the entries there are, as they come and go, and
/// those a rule derives are among them.
#[dialog_common::test]
async fn it_answers_by_the_entries_there_are() -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook
        .submit(&format!(
            "{CLAIMS} (concept :m/from :the xyz.m/from :as natural)
             (rule (deduce (?x :o/x* ?v)) (?x :m/b* ?v) (unless (?x :m/e* {{_ 3}})))
             (rule (deduce (?x :m/e* {{:d ?v}})) (?x :m/from* ?v))"
        ))
        .await?;
    for (write, left) in [
        (
            "(assert (c:1 :m/b* 1)) (assert (c:2 :m/b* 1))",
            &["c:1", "c:2"][..],
        ),
        ("(assert (c:1 :m/e* {:a 3}))", &["c:2"]),
        ("(assert (c:2 :m/e* {:q 4}))", &["c:2"]),
        ("(retract (c:1 :m/e* {:a 3}))", &["c:1", "c:2"]),
        ("(assert (c:2 :m/from* 3))", &["c:1"]),
        ("(retract (c:2 :m/from* 3))", &["c:1", "c:2"]),
    ] {
        notebook.submit(write).await?;
        let found = subjects(&mut notebook, "(?x :o/x* ?v)").await?;
        assert_eq!(found, left, "after {write}");
    }
    Ok(())
}

/// A rule another replica stored answers where it was pulled.
#[dialog_common::test]
async fn it_answers_a_rule_a_peer_stored() -> Result<()> {
    let (mut main, mut other) = Notebook::open_two().await?;
    other
        .submit(&format!(
            "{CLAIMS} (rule (deduce (?x :o/x* ?v)) (?x :m/b* ?v) (unless (?x :m/e* {{_ 3}})))"
        ))
        .await?;
    other.submit(FACTS).await?;
    main.branch
        .set_upstream(&other.branch)
        .perform(&main.operator)
        .await?;
    main.branch
        .pull(Download::MinimalRanges)
        .perform(&main.operator)
        .await?;
    main.submit(CLAIMS).await?;
    let found = subjects(&mut main, "(?x :o/x* ?v)").await?;
    assert_eq!(found, ["c:2", "c:3", "c:4"]);
    Ok(())
}

/// A rule is one in whatever order its premises stand and whatever its
/// variables are called.
#[dialog_common::test]
fn it_gives_a_rule_one_identity() -> Result<()> {
    let mut rules = Vec::new();
    for rule in [
        "(rule (deduce (?x :o/x* ?v)) (?x :m/b* ?v) (unless (?x :m/e* {_ 3})))",
        "(rule (deduce (?x :o/x* ?v)) (unless (?x :m/e* {_ 3})) (?x :m/b* ?v))",
        "(rule (deduce (?b :o/x* ?a)) (?b :m/b* ?a) (unless (?b :m/e* {_ 3})) (unless (?b :m/e* {_ 3})))",
    ] {
        let checked = check(&Analyzer::new()?, &format!("{CLAIMS} {rule}"));
        rules.extend(checked.steps().iter().filter_map(|step| match step {
            Step::Deduce(rule) => Some(rule.this()),
            _ => None,
        }));
    }
    assert_eq!(rules.len(), 3);
    assert!(rules.iter().all(|rule| *rule == rules[0]), "{rules:?}");
    Ok(())
}

/// A rule that denies the entry it concludes is refused where it is saved, as
/// one of a plain relation is, and nothing of it is written. One that denies
/// an entry at another key denies nothing it concludes.
#[dialog_common::test]
async fn it_refuses_a_rule_that_denies_what_it_concludes() -> Result<()> {
    for (absent, refused) in [
        ("(?x :m/e* {:d 3})", true),
        ("(?x :m/e* {_ 3})", true),
        ("(?x :m/d* 3)", true),
        ("(?x :m/e* {:q 3})", false),
    ] {
        let mut notebook = Notebook::open().await?;
        notebook
            .submit(&format!("{CLAIMS} (concept :m/d :the xyz.m.e/d :as any)"))
            .await?;
        let rule = format!("(rule (deduce (?x :m/e* {{:d ?v}})) (?x :m/b* ?v) (unless {absent}))");
        let saved = notebook.submitted(&rule).await;
        match refused {
            true => {
                let error = saved.expect_err("it denies what it concludes");
                assert!(
                    matches!(
                        error.downcast_ref(),
                        Some(ApplyError::Commit(CommitError::InvalidRule {
                            reason: RuleError::TestsItself { .. },
                            ..
                        }))
                    ),
                    "{absent}: {error:?}"
                );
            }
            false => assert!(saved.is_ok(), "{absent}: {saved:?}"),
        }
        notebook
            .submit("(assert (c:1 :m/b* 1)) (assert (c:2 :m/b* 2)) (assert (c:2 :m/e* {:q 3}))")
            .await?;
        let (rows, said) = notebook.submit("(?x :m/e* {?k ?v})").await?;
        let written = "(c:2 :m/e* {\"q\" 3})".to_string();
        let derived = "(c:1 :m/e* {\"d\" 1})".to_string();
        match refused {
            true => assert_eq!(rows, [written], "{absent}"),
            false => assert_eq!(rows, [derived, written], "{absent}"),
        }
        assert!(said.is_empty(), "{absent}: {said:?}");
    }
    Ok(())
}

/// A key or a value nothing binds is refused by its name.
#[dialog_common::test]
fn it_refuses_what_nothing_binds() -> Result<()> {
    for (absent, name) in [("(?x :m/e* {?k 3})", "?k"), ("(?x :m/e* {_ ?w})", "?w")] {
        for (rule, select) in ways(absent) {
            let text = if rule.is_empty() { select } else { rule };
            let checked = check(&Analyzer::new()?, &format!("{CLAIMS} {text}"));
            let refused: Vec<_> = checked
                .refusals()
                .filter_map(|refused| refused.refusal.as_ref())
                .collect();
            assert!(
                matches!(refused.as_slice(), [Error::Refused(said)]
                    if said.starts_with(&format!("{name} is in `unless`"))),
                "{text}: {refused:?}"
            );
        }
    }
    Ok(())
}
