//! Rules that conclude one relation answer together, whatever the sign of
//! the numbers written in their heads, and whether they are whole (#1319):
//! a written `2`, `-1` and `2.5` are of three types where they stand alone,
//! and no rule is left out for that.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What the rules read, and the relations they conclude.
const CLAIMS: &str = "(concept :n/z :the app.n/z :as integer)
    (concept :n/v :the app.n/v :as integer)
    (concept :h/i :the demo.h/i :as integer)
    (concept :h/f :the demo.h/f :as float)
    (concept :h/a :the demo.h/a :as any)
    (concept :h/r :the demo.h/r :as {:n integer})";

/// A fact each of the two rules reads.
const FACTS: &str = "(assert (n:3 :n/z* 7)) (assert (n:3 :n/v* 4))";

/// What each head concludes of a written number, and how a row shows it.
const HEADS: [(&str, &str, &str); 4] = [
    ("(?t :h/i* N)", "(select (?t :h/i* ?x))", "(n:3 :h/i* N)"),
    ("(?t :h/f* N)", "(select (?t :h/f* ?x))", "(n:3 :h/f* N.0)"),
    ("(?t :h/a* N)", "(select (?t :h/a* ?x))", "(n:3 :h/a* N)"),
    (
        "(?t :h/r* {:n N})",
        "(select (?t :h/r* {:n ?x}))",
        "(n:3 :h/r* {:n N})",
    ),
];

/// The rule concluding `head` of `number` from what `body` reads.
fn rule(head: &str, number: &str, body: &str) -> String {
    format!("(rule (deduce {}) {body})", head.replace('N', number))
}

/// The two rules of `head`, one of a negative number and one of a natural.
fn rules(head: &str) -> [String; 2] {
    [
        rule(head, "-1", "(?t :n/v* 4)"),
        rule(head, "2", "(?t :n/z* _) (unless (?t :n/v* 1))"),
    ]
}

/// The rows `select` answers in `notebook`, no rule left out of the read.
async fn rows(notebook: &mut Notebook, select: &str) -> Result<Vec<String>> {
    let (mut rows, diagnostics) = notebook.submit(select).await?;
    assert!(diagnostics.is_empty(), "{select}: {diagnostics:?}");
    rows.sort();
    Ok(rows)
}

/// Both rules answer, whichever is written first.
#[dialog_common::test]
async fn it_answers_both_rules_whatever_the_sign_of_their_numbers() -> Result<()> {
    for (head, select, row) in HEADS {
        for reversed in [false, true] {
            let mut rules = rules(head);
            if reversed {
                rules.reverse();
            }
            let mut notebook = Notebook::open().await?;
            for document in [CLAIMS, FACTS, &rules[0], &rules[1]] {
                notebook.submit(document).await?;
            }
            assert_eq!(
                rows(&mut notebook, select).await?,
                [row.replace('N', "-1"), row.replace('N', "2")],
                "{rules:?}"
            );
        }
    }
    Ok(())
}

/// The rules of a whole number and of a fraction both answer, in a relation
/// that holds both.
#[dialog_common::test]
async fn it_answers_a_whole_number_beside_a_fraction() -> Result<()> {
    for (head, select, answers) in [
        (
            "(?t :h/f* N)",
            "(select (?t :h/f* ?x))",
            ["(n:3 :h/f* 1.0)", "(n:3 :h/f* 2.5)"],
        ),
        (
            "(?t :h/a* N)",
            "(select (?t :h/a* ?x))",
            ["(n:3 :h/a* 1)", "(n:3 :h/a* 2.5)"],
        ),
    ] {
        for reversed in [false, true] {
            let mut rules = [
                rule(head, "1", "(?t :n/z* _)"),
                rule(head, "2.5", "(?t :n/v* _)"),
            ];
            if reversed {
                rules.reverse();
            }
            let mut notebook = Notebook::open().await?;
            for document in [CLAIMS, FACTS, &rules[0], &rules[1]] {
                notebook.submit(document).await?;
            }
            assert_eq!(rows(&mut notebook, select).await?, answers, "{rules:?}");
        }
    }
    Ok(())
}

/// A relation claimed `integer` holds no `2.5`: the rule that would conclude
/// one is refused where it is checked, before the whole number's rule or
/// after it, and that rule answers.
#[dialog_common::test]
async fn it_refuses_a_fraction_in_a_head_of_whole_numbers() -> Result<()> {
    let whole = rule("(?t :h/i* N)", "1", "(?t :n/z* _)");
    let fraction = rule("(?t :h/i* N)", "2.5", "(?t :n/v* _)");
    for reversed in [false, true] {
        let mut notebook = Notebook::open().await?;
        for document in [CLAIMS, FACTS] {
            notebook.submit(document).await?;
        }
        if !reversed {
            notebook.submit(&whole).await?;
        }
        let refused = format!("{:#}", notebook.submit(&fraction).await.unwrap_err());
        assert!(refused.contains("`2.5` is no integer"), "{refused}");
        if reversed {
            notebook.submit(&whole).await?;
        }
        assert_eq!(
            rows(&mut notebook, "(select (?t :h/i* ?x))").await?,
            ["(n:3 :h/i* 1)"]
        );
    }
    Ok(())
}

/// `min` and `max` elect among what both rules conclude.
#[dialog_common::test]
async fn it_elects_among_numbers_of_either_sign() -> Result<()> {
    for reversed in [false, true] {
        let mut rules = rules("(?t :h/i* N)");
        if reversed {
            rules.reverse();
        }
        let mut notebook = Notebook::open().await?;
        for document in [
            CLAIMS,
            FACTS,
            &rules[0],
            &rules[1],
            "(concept :h/least :the demo.h/least :as {:n any})
             (rule (deduce (?t :h/least {:n (min ?x)})) (?t :n/z* _) (?t :h/i* ?x))
             (concept :h/most :the demo.h/most :as {:n any})
             (rule (deduce (?t :h/most {:n (max ?x)})) (?t :n/z* _) (?t :h/i* ?x))",
        ] {
            notebook.submit(document).await?;
        }
        assert_eq!(
            rows(&mut notebook, "(select (?t :h/least {:n ?x}))").await?,
            ["(n:3 :h/least {:n -1})"]
        );
        assert_eq!(
            rows(&mut notebook, "(select (?t :h/most {:n ?x}))").await?,
            ["(n:3 :h/most {:n 2})"]
        );
    }
    Ok(())
}

/// Each replica wrote one of the rules, and both answer once one has pulled
/// the other.
#[dialog_common::test]
async fn it_answers_beside_a_peers_rule_of_the_other_sign() -> Result<()> {
    for (head, select, row) in HEADS {
        for reversed in [false, true] {
            let mut rules = rules(head);
            if reversed {
                rules.reverse();
            }
            let (mut ours, mut theirs) = Notebook::open_two().await?;
            for document in [CLAIMS, FACTS, &rules[0]] {
                ours.submit(document).await?;
            }
            for document in [CLAIMS, &rules[1]] {
                theirs.submit(document).await?;
            }
            ours.branch
                .set_upstream(&theirs.branch)
                .perform(&ours.operator)
                .await?;
            ours.branch
                .pull(dialog_repository::Download::MinimalRanges)
                .perform(&ours.operator)
                .await?;
            assert_eq!(
                rows(&mut ours, select).await?,
                [row.replace('N', "-1"), row.replace('N', "2")],
                "{rules:?}"
            );
        }
    }
    Ok(())
}
