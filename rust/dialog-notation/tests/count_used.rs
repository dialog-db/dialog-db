//! What a condition names of all that others find, `(?c = (count ?i))`, is a
//! variable like any other: a value that joins, one a formula takes, one
//! `unless` denies, one another gather is made of, and one several heads show.
//! A rule, a select asked once and one that is followed answer the same, also
//! when the count changes.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/row.rs"]
mod row;

use anyhow::{Context as _, Result};
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::view::shape::ShapeError;
use dialog_notation::{Analyzer, Error};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMED: &str = r#"
    (concept :list/name :the app.list/name :as text)
    (concept :list/item :the app.list/item :as entity)
    (concept :list/cap :the app.list/cap :as natural)
    (concept :list/of :the app.list/of :as entity)
    (concept :badge/at :the app.badge/at :as natural)
    (concept :badge/name :the app.badge/name :as text)
    (concept :board/name :the app.board/name :as text)
    (concept :out/one :the app.out/one :as any)
    (concept :out/two :the app.out/two :as any)
    (concept :out/badge :the app.out/badge :as entity)"#;

/// `l:1` has two items and `l:2` none, both of `b:1`, and there is a badge for 0,
/// for 2 and for 3.
const HELD: &str = r#"
    (assert (l:1 :list/name "a"))
    (assert (l:2 :list/name "b"))
    (assert (b:1 :board/name "both"))
    (assert (l:1 :list/of b:1))
    (assert (l:2 :list/of b:1))
    (assert (l:1 :list/item* i:1))
    (assert (l:1 :list/item* i:2))
    (assert (l:1 :list/cap 2))
    (assert (l:2 :list/cap 2))
    (assert (g:0 :badge/at 0))
    (assert (g:2 :badge/at 2))
    (assert (g:3 :badge/at 3))
    (assert (g:0 :badge/name "none"))
    (assert (g:2 :badge/name "two"))
    (assert (g:3 :badge/name "three"))"#;

const COUNTED: &str = "(?l :list/name _) (?l :list/item* ?i) (?c = (count ?i))";

/// What `select` answers, asked once and followed, under `rules`, before `l:1`
/// has a third item, with it, and once it is taken away.
async fn answers(rules: &str, select: &str) -> Result<[Vec<String>; 3]> {
    let mut notebook = Notebook::open().await?;
    for forms in [CLAIMED, HELD, rules] {
        if !forms.is_empty() {
            notebook.submit(forms).await.context(rules.to_string())?;
        }
    }
    let query = notebook.select(select)?;
    let live = Live::new(notebook.branch.clone());
    let mut standing = live.standing(query)?;
    let mut found: [Vec<String>; 3] = Default::default();
    let steps = [
        None,
        Some("(assert (l:1 :list/item* i:3))"),
        Some("(retract (l:1 :list/item* i:3))"),
    ];
    let mut followed: Vec<String> = Vec::new();
    for (found, step) in found.iter_mut().zip(steps) {
        if let Some(step) = step {
            notebook.submit(step).await?;
        }
        if let Some(rows) = standing.poll(&notebook.operator).await? {
            followed = rows.iter().map(row::value).collect();
            followed.sort();
        }
        *found = notebook.submit(select).await?.0;
        found.sort();
        assert_eq!(followed, *found, "{rules} {select}");
    }
    Ok(found)
}

/// A rule that concludes `head`, of a list `?l` with its items counted, `?c`,
/// and of `more`.
fn counted(head: &str, more: &str) -> String {
    format!("(rule (deduce {head}) {COUNTED} {more})")
}

#[dialog_common::test]
async fn it_takes_a_count_for_a_variable_like_any_other() -> Result<()> {
    let one = "(?l :out/one ?v)";
    let badges = ["(l:1 :out/badge* g:2)", "(l:2 :out/badge* g:0)"];
    let more = ["(l:1 :out/badge* g:3)", "(l:2 :out/badge* g:0)"];
    let more_than_none = format!(
        "(deduce {{:assert #{{(?l :out/one ?c) (?l :out/two {{:n ?c}})}} \
         :when #{{{COUNTED} (?c > 0)}}}})"
    );
    for (rules, select, first, then) in [
        // A value that joins, either way round.
        (
            counted("(?l :out/badge* ?b)", "(?b :badge/at ?c)"),
            "(?l :out/badge* ?b)",
            badges.as_slice(),
            more.as_slice(),
        ),
        (
            counted("(?b :out/badge* ?l)", "(?b :badge/at ?c)"),
            "(?b :out/badge* ?l)",
            &["(g:0 :out/badge* l:2)", "(g:2 :out/badge* l:1)"],
            &["(g:0 :out/badge* l:2)", "(g:3 :out/badge* l:1)"],
        ),
        // One a formula takes.
        (
            counted("(?l :out/one ?s)", "({:of ?c :with 1} math-sum ?s)"),
            one,
            &["(l:1 :out/one 3)", "(l:2 :out/one 1)"],
            &["(l:1 :out/one 4)", "(l:2 :out/one 1)"],
        ),
        // One that must not be the cap, and one that has to be.
        (
            counted(
                "(?l :out/one ?x)",
                "(?l :list/name ?x) (unless (?l :list/cap ?c))",
            ),
            one,
            &["(l:2 :out/one \"b\")"],
            &["(l:1 :out/one \"a\")", "(l:2 :out/one \"b\")"],
        ),
        (
            counted("(?l :out/one ?c)", "(?l :list/cap ?c)"),
            one,
            &["(l:1 :out/one 2)"],
            &[],
        ),
        // In two heads.
        (
            more_than_none.clone(),
            one,
            &["(l:1 :out/one 2)"],
            &["(l:1 :out/one 3)"],
        ),
        (
            more_than_none,
            "(?l :out/two ?v)",
            &["(l:1 :out/two {:n 2})"],
            &["(l:1 :out/two {:n 3})"],
        ),
        // What another gather orders by, holds in each row, and elects by.
        (
            "(rule (deduce (?p :out/one (list ?x :by ?c))) (?p :board/name _) (?l :list/of ?p) \
             (?l :list/name ?x) (?l :list/item* ?i) (?c = (count ?i)))"
                .into(),
            one,
            &["(b:1 :out/one [\"b\" \"a\"])"],
            &["(b:1 :out/one [\"b\" \"a\"])"],
        ),
        (
            "(rule (deduce (?p :out/one (list {:x ?x :n ?c} :by ?x))) (?p :board/name _) \
             (?l :list/of ?p) (?l :list/name ?x) (?l :list/item* ?i) (?c = (count ?i)))"
                .into(),
            one,
            &["(b:1 :out/one [{:n 2 :x \"a\"} {:n 0 :x \"b\"}])"],
            &["(b:1 :out/one [{:n 3 :x \"a\"} {:n 0 :x \"b\"}])"],
        ),
        (
            "(rule (deduce (?p :out/one {:n (max ?c) :l ?l})) (?p :board/name _) \
             (?l :list/of ?p) (?l :list/item* ?i) (?c = (count ?i)))"
                .into(),
            one,
            &["(b:1 :out/one {:l l:1 :n 2})"],
            &["(b:1 :out/one {:l l:1 :n 3})"],
        ),
        // In a select alone.
        (
            String::new(),
            "(query (deduce (my:row :my/row* {:l ?l :x ?x})) (?l :list/name ?x) (?l :list/item* ?i) (?c = (count ?i)) \
             (unless (?l :list/cap ?c)))",
            &["{:l l:2 :x \"b\"}"],
            &["{:l l:1 :x \"a\"}", "{:l l:2 :x \"b\"}"],
        ),
        (
            String::new(),
            "(query (deduce (my:row :my/row* {:l ?l :x ?x})) (?l :list/name ?x) (?l :list/item* ?i) (?c = (count ?i)) \
             ({:of ?c :with 1} math-sum ?s) (_ :badge/at ?s))",
            &["{:l l:1 :x \"a\"}"],
            &[],
        ),
    ] {
        assert_eq!(
            answers(&rules, select).await?,
            [first, then, first],
            "{rules} {select}"
        );
    }
    Ok(())
}

/// Why `rule` is refused when it is saved.
fn refused(rule: &str) -> Result<Error> {
    let checked = check(&Analyzer::new()?, &format!("{CLAIMED}\n{rule}"));
    let first = checked.refusals().next();
    first
        .and_then(|refused| refused.refusal.clone())
        .with_context(|| format!("taken: {rule}"))
}

/// Several badges may stand at one number, so a name that holds one badge a list
/// is refused; and a count is one value, of which none is the greatest.
#[dialog_common::test]
fn it_refuses_what_a_count_gives_several_of_and_a_gather_of_one() -> Result<()> {
    let error = refused(&counted("(?l :out/badge ?b)", "(?b :badge/at ?c)"))?;
    assert!(
        matches!(&error, Error::Shape(ShapeError::Undetermined(free)) if free == "b"),
        "{error:?}"
    );
    for rule in [
        counted("(?l :out/one ?m)", "(?m = (max ?c))"),
        counted("(?l :out/one (max ?c))", ""),
        counted("(?l :out/one ?m)", "(?m = (count ?c)) (?m > 0)"),
    ] {
        let error = refused(&rule)?;
        assert!(
            matches!(&error, Error::Refused(why) if why.contains("is one value already")),
            "{error:?}"
        );
    }
    Ok(())
}

/// What a rule's author calls a thing says nothing about the rule: one that
/// reads its count answers the same when a thing of its own is called `?s` or
/// `?v`, as the rule that keeps the count calls its two.
#[dialog_common::test]
async fn it_counts_whatever_the_things_are_called() -> Result<()> {
    let rule = |board: &str, list: &str, item: &str| {
        format!(
            "(rule (deduce ({board} :out/one ?n)) ({board} :board/name _) \
             ({list} :list/of {board}) ({list} :list/item* {item}) \
             (?n = (count {item})) (?n > 1))"
        )
    };
    let named = [
        ("?b", "?l", "?i"),
        ("?b", "?s", "?i"),
        ("?b", "?v", "?i"),
        ("?b", "?s", "?v"),
        ("?s", "?v", "?i"),
        ("?s", "?v", "?s2"),
        ("?v", "?s", "?v2"),
        ("?v", "?l", "?s"),
    ];
    for (board, list, item) in named {
        let rule = rule(board, list, item);
        let [before, more, after] = answers(&rule, "(?x :out/one ?n)").await?;
        assert_eq!(before, ["(b:1 :out/one 2)"], "{rule}");
        assert_eq!(more, ["(b:1 :out/one 3)"], "{rule}");
        assert_eq!(after, before, "{rule}");
    }
    Ok(())
}

/// A count another condition reads is kept as a fact of what it is told by,
/// which has to be an entity. One told by a text or a number is refused when
/// it is saved, and the message says why and what to write; with the count
/// read by nothing else the rule is taken (#2818).
#[dialog_common::test]
async fn it_says_that_a_count_read_is_told_by_an_entity() -> Result<()> {
    for (told, kind) in [(":list/name", "text"), (":list/cap", "natural")] {
        let rule = |more: &str| {
            format!(
                "(rule (deduce (?l :out/one [?b ?n])) (?l :list/of _) (?l {told} ?b) \
                 (?o {told} ?b) (?o :list/item* ?i) (?n = (count ?i)) {more})"
            )
        };
        assert!(refused(&rule("")).is_err(), "{told} is refused");
        let error = refused(&rule("(?n > 1)"))?;
        assert!(matches!(error, Error::Unsupported(_)), "{error:?}");
        let said = error.to_string();
        assert!(
            said.contains(&format!("one for each ?b, a value of type {kind} by (?"))
                && said.contains("conclude it by a rule of its own"),
            "{said}"
        );
    }
    // What the message says to write.
    let apart = "(concept :app/count :the app.out/count :as natural) \
         (rule (deduce (?each :app/count (count ?i))) (?each :list/of _) \
         (?each :list/cap ?b) (?o :list/cap ?b) (?o :list/item* ?i)) \
         (rule (deduce (?l :out/one [?b ?n])) (?l :list/cap ?b) (?l :app/count ?n) (?n > 1))";
    let [before, more, _] = answers(apart, "(?x :out/one ?n)").await?;
    assert_eq!(before, ["(l:1 :out/one [2 2])", "(l:2 :out/one [2 2])"]);
    assert_eq!(more, ["(l:1 :out/one [2 3])", "(l:2 :out/one [2 3])"]);
    Ok(())
}

/// What `max` and `min` name is a variable like any other too: a select whose
/// condition reads it answers what the rule with the same conditions
/// concludes, asked once and followed.
#[dialog_common::test]
async fn it_takes_the_greatest_for_a_variable_like_any_other() -> Result<()> {
    const LED: &str = "(?b :board/name _) (?l :list/of ?b) (?l :list/item* ?i)";
    for (named, [first, then]) in [
        ("(?top = (max ?i))", ["i:2", "i:3"]),
        ("(?top = (min ?i))", ["i:1", "i:1"]),
    ] {
        let when = format!("{LED} {named} (?held :list/item* ?top)");
        let shown = |top: &str| vec![format!("{{:board b:1 :held l:1 :top {top}}}")];
        let expected = [shown(first), shown(then), shown(first)];
        let select = format!(
            "(query (deduce (my:row :my/row* {{:board ?b :held ?held :top ?top}})) {when})"
        );
        assert_eq!(answers("", &select).await?, expected, "{select}");

        let rule = format!("(rule (deduce (?b :out/one* {{:held ?held :top ?top}})) {when})");
        let concluded = "(query (deduce (my:row :my/row* {:board ?b :held ?held :top ?top})) \
                         (?b :out/one* {:held ?held :top ?top}))";
        assert_eq!(answers(&rule, concluded).await?, expected, "{rule}");
    }
    Ok(())
}
