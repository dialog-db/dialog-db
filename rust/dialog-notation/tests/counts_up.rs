//! A rule that counts one more than what it reads of the relation it
//! concludes, one value of each thing: the depth of a thing in a tree.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[path = "support/session.rs"]
mod session;
use session::Notebook;

use anyhow::Result;
use dialog_repository::Download;

const CLAIMS: &str = "(concept :t/from :the app.t/from :as natural)
    (concept :t/up :the app.t/up :as entity)
    (concept :t/also :the app.t/also :as entity)
    (concept :t/depth :the app.t/depth :as natural)
    (concept :t/note :the app.t/note :as text)
    (concept :t/said :the app.t/said :as text)
    (concept :rule/error :the dialog.rule/error :as text)";
const START: &str = "(rule (deduce (?t :t/depth ?d)) (?t :t/from ?d))";
const STEP: &str = "(rule (deduce (?t :t/depth ?d)) (?t :t/up ?u) (?u :t/depth ?p)
    ({:of ?p :with 1} math-sum ?d))";
const ALSO: &str = "(rule (deduce (?t :t/depth ?d)) (?t :t/also ?u) (?u :t/depth ?p)
    ({:of ?p :with 1} math-sum ?d))";
const SAID: &str = "(rule (deduce (?t :t/said ?n)) (?t :t/note ?n))";
const DEPTHS: &str = "(select (?t :t/depth ?d))";

/// `c` is under two things, `p` and `q`, each of a depth of its own.
const TWO_PARENTS: [&str; 5] = [
    "(assert (t:p :t/from 1))",
    "(assert (t:q :t/from 5))",
    "(assert (t:c :t/up t:p))",
    "(assert (t:c :t/also t:q))",
    "(assert (t:d :t/up t:c))",
];

fn orders<'a>(of: &[&'a str]) -> Vec<Vec<&'a str>> {
    if of.is_empty() {
        return vec![vec![]];
    }
    let mut every = Vec::new();
    for at in 0..of.len() {
        let mut rest = of.to_vec();
        let first = rest.remove(at);
        for order in orders(&rest) {
            every.push([vec![first], order].concat());
        }
    }
    every
}

/// Each thing of a chain is as deep as it stands, however long the chain.
#[dialog_common::test]
async fn it_counts_a_chain_of_any_length() -> Result<()> {
    for size in [2, 100, 1_000] {
        let mut book = Notebook::open().await?;
        book.submit(CLAIMS).await?;
        book.submit(&format!("{START}\n{STEP}\n(assert (t:0 :t/from 0))"))
            .await?;
        let facts: Vec<String> = (1..size)
            .map(|n| format!("(assert (t:{n} :t/up t:{}))", n - 1))
            .collect();
        book.submit(&facts.join("\n")).await?;
        let mut rows = book.submit(DEPTHS).await?.0;
        let mut each: Vec<String> = (0..size).map(|n| format!("(t:{n} :t/depth {n})")).collect();
        rows.sort();
        each.sort();
        assert_eq!(rows, each, "{size} things");
    }
    Ok(())
}

/// Things under each other in a ring have no depth, and the count of one has no
/// end. The rule that counts is set aside and reported under its relation: no
/// number it began is answered, and what the other rules conclude is.
#[dialog_common::test]
async fn it_sets_aside_a_count_round_a_ring_and_answers_the_rest() -> Result<()> {
    let mut book = Notebook::open().await?;
    book.submit(CLAIMS).await?;
    book.submit(&format!("{START}\n{STEP}\n{SAID}")).await?;
    book.submit("(assert (t:0 :t/from 0 :t/note \"x\" :t/up t:1))\n(assert (t:1 :t/up t:0))")
        .await?;
    assert_eq!(book.submit(DEPTHS).await?.0, ["(t:0 :t/depth 0)"]);
    let said = book.submit("(select (?t :t/said ?n))").await?.0;
    assert_eq!(said, [r#"(t:0 :t/said "x")"#]);
    let errors = book.submit("(select (?r :rule/error ?why))").await?.0;
    assert!(
        matches!(&errors[..], [one] if one.contains("unsettled") && one.contains("app.t/depth")),
        "{errors:?}"
    );
    Ok(())
}

/// Which of two parents a thing has its depth from is not said by the order of
/// one document, neither that of its facts nor that of its rules.
#[dialog_common::test]
async fn it_answers_alike_in_whatever_order_one_document_says_it() -> Result<()> {
    let mut answers = Vec::new();
    for rules in orders(&[START, STEP, ALSO]) {
        for facts in [
            TWO_PARENTS.to_vec(),
            TWO_PARENTS.iter().rev().copied().collect(),
        ] {
            for text in [[rules.clone(), facts.clone()], [facts, rules.clone()]] {
                let mut book = Notebook::open().await?;
                book.submit(CLAIMS).await?;
                book.submit(&text.concat().join("\n")).await?;
                let mut rows = book.submit(DEPTHS).await?.0;
                rows.sort();
                answers.push(rows);
            }
        }
    }
    answers.sort();
    answers.dedup();
    assert_eq!(answers.len(), 1, "{answers:?}");
    Ok(())
}

/// Two devices that hold the same rules and facts answer the same, whichever
/// wrote which and in whatever order.
#[dialog_common::test]
async fn it_answers_alike_on_two_devices_once_each_has_what_the_other_wrote() -> Result<()> {
    for (n, facts) in orders(&TWO_PARENTS).into_iter().enumerate().step_by(5) {
        let (mut one, mut other) = Notebook::open_two().await?;
        for (book, rules) in [
            (&mut one, [START, STEP, ALSO]),
            (&mut other, [ALSO, START, STEP]),
        ] {
            book.submit(CLAIMS).await?;
            for rule in rules {
                book.submit(rule).await?;
            }
        }
        for (at, fact) in facts.iter().enumerate() {
            let writer = if (n >> at) & 1 == 0 {
                &mut one
            } else {
                &mut other
            };
            writer.submit(fact).await?;
        }
        for (into, from) in [(&one, &other), (&other, &one)] {
            into.branch
                .set_upstream(&from.branch)
                .perform(&into.operator)
                .await?;
            into.branch
                .pull(Download::MinimalRanges)
                .perform(&into.operator)
                .await?;
        }
        let mut answers = Vec::new();
        for book in [&mut one, &mut other] {
            let mut rows = book.submit(DEPTHS).await?.0;
            rows.sort();
            answers.push(rows);
        }
        assert_eq!(answers[0], answers[1], "{facts:?}");
    }
    Ok(())
}
