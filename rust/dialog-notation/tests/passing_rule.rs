//! A rule that only passes along what another concludes is not set aside for
//! a cycle that two others close (#1687): one of those two is, in every order
//! the rules are saved in, in one document, and where a peer wrote them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :p/w :the xyz.p/w :as entity)
    (concept :k/a :the xyz.k/a :as integer) (concept :m/b :the xyz.m/b :as integer)
    (concept :c/n :the xyz.c/n :as any) (concept :c/m :the xyz.c/m :as any)
    (concept :s/p :the xyz.s/p :as any) (concept :s/q :the xyz.s/q :as any)
    (concept :rule/quarantined :the dialog.rule/quarantined :as entity)";

/// Two that close a cycle through an absence test, as one decides on the value
/// it reads, and one that passes `:m/b` along.
const PASSING: [&str; 3] = [
    "(rule (deduce (?p :k/a ?v)) (?p :p/w ?q) (?q :m/b ?v) (?v < 9))",
    "(rule (deduce (?p :m/b ?v)) (?p :p/w ?q) (?q :k/a ?v))",
    "(rule (deduce (?p :m/b ?v)) (?p :p/w ?q) (?q :m/b ?v))",
];

/// One that makes a cycle through its `unless` with each of the others.
const SHARED: [&str; 3] = [
    "(rule (deduce (?x :s/p ?v)) (?x :c/n ?v) (unless (?x :s/q ?v)))",
    "(rule (deduce (?x :s/q ?v)) (?x :s/p ?v))",
    "(rule (deduce (?x :s/q ?v)) (?x :s/p ?v) (?x :c/m ?v))",
];

const ORDERS: [[usize; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];

const FACTS: &str = "(assert (a:1 :p/w a:2)) (assert (a:2 :p/w a:3)) (assert (a:3 :m/b 7))
    (assert (a:1 :c/n 7)) (assert (a:1 :c/m 7))";

/// What is set aside, and what `relation` answers.
async fn said(notebook: &mut Notebook, relation: &str) -> Result<(Vec<String>, Vec<String>)> {
    let (aside, _) = notebook
        .submit("(select (?r :rule/quarantined* ?c))")
        .await?;
    let select = format!("(select (?p {relation} ?v))");
    let (rows, _) = notebook.submit(&select).await?;
    Ok((aside, rows))
}

/// What is set aside, and what `relation` answers, of `rules` saved in this
/// order, in one document or one at a time: the same where they are written
/// and on a peer that pulled them.
async fn saved(
    rules: [&str; 3],
    whole: bool,
    relation: &str,
) -> Result<(Vec<String>, Vec<String>)> {
    let (mut one, mut other) = Notebook::open_two().await?;
    one.submit(CLAIMS).await?;
    match whole {
        true => {
            one.lands(&rules.join("\n")).await?;
        }
        false => {
            for rule in rules {
                one.lands(rule).await?;
            }
        }
    }
    one.submit(FACTS).await?;
    let here = said(&mut one, relation).await?;
    let upstream = other.branch.set_upstream(&one.branch);
    upstream.perform(&other.operator).await?;
    let pull = other
        .branch
        .pull(dialog_repository::Download::MinimalRanges);
    pull.perform(&other.operator).await?;
    other.submit(CLAIMS).await?;
    assert_eq!(said(&mut other, relation).await?, here, "{rules:?} pulled");
    Ok(here)
}

#[dialog_common::test]
async fn it_keeps_a_rule_that_passes_a_value_along() -> Result<()> {
    for order in ORDERS {
        for whole in [true, false] {
            let (aside, rows) = saved(order.map(|at| PASSING[at]), whole, ":m/b").await?;
            assert_eq!(aside.len(), 1, "{order:?}, whole {whole}: {aside:?}");
            for of in ["a:1", "a:2", "a:3"] {
                let row = format!("({of} :m/b 7)");
                assert!(rows.contains(&row), "{order:?}, whole {whole}: {rows:?}");
            }
        }
    }
    Ok(())
}

/// One that counts up from the one value it reads decides on none, so the three
/// answer: `a:2` is passed the 7 of `a:3` and counts it to an 8, which `a:1` is
/// passed beside the 7 of `a:2`. Both come of the same facts, so its value is
/// that of the rule saved later, the greater where one document holds both, and
/// it counts from the 7. That nothing counts for ever is up to
/// the facts: one that does is left out (`inherited`).
#[dialog_common::test]
async fn it_counts_up_from_a_value_passed_along() -> Result<()> {
    let counts =
        "(rule (deduce (?p :k/a ?u)) (?p :p/w ?q) (?q :m/b ?v) ({:of ?v :with 1} math-sum ?u))";
    let rules = [counts, PASSING[1], PASSING[2]];
    for order in ORDERS {
        for whole in [true, false] {
            let place = |rule: usize| order.iter().position(|at| *at == rule);
            let first = if whole || place(1) > place(2) { 8 } else { 7 };
            for (relation, values) in [
                (":m/b", &[("a:1", first), ("a:2", 7), ("a:3", 7)][..]),
                (":k/a", &[("a:1", 8), ("a:2", 8)]),
            ] {
                let (aside, rows) = saved(order.map(|at| rules[at]), whole, relation).await?;
                assert!(aside.is_empty(), "{order:?}, whole {whole}: {aside:?}");
                let expected: Vec<String> = values
                    .iter()
                    .map(|(of, value)| format!("({of} {relation} {value})"))
                    .collect();
                assert_eq!(rows, expected, "{order:?}, whole {whole}");
            }
        }
    }
    Ok(())
}

/// Two rules each make a cycle with a third, the one with the `unless`. Saved
/// first, that one stays and answers, though setting it aside would end both
/// cycles; saved after either, it goes alone.
#[dialog_common::test]
async fn it_sets_aside_no_rule_for_one_saved_after_it() -> Result<()> {
    for order in ORDERS {
        let (aside, rows) = saved(order.map(|at| SHARED[at]), false, ":s/p").await?;
        let (gone, answered) = match order[0] {
            0 => (2, vec!["(a:1 :s/p 7)".to_string()]),
            _ => (1, Vec::new()),
        };
        assert_eq!(aside.len(), gone, "{order:?}: {aside:?}");
        assert_eq!(rows, answered, "{order:?}");
    }
    Ok(())
}
