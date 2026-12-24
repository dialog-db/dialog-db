//! Rules that conclude one relation answer together, whatever the sign of
//! the numbers written in their heads (#1319): a written `2` and a written
//! `-1` are of different types where they stand alone, and what the
//! relation's claim says is the type of both.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

/// What the rules read, and the relations they conclude.
const CLAIMS: &str = "(claim (:n/z* integer) :app.n/z)
    (claim (:n/v* integer) :app.n/v)
    (claim (:h/i* integer) :demo.h/i)
    (claim (:h/f* float) :demo.h/f)
    (claim (:h/a* any) :demo.h/a)
    (claim (:h/r* {:n integer}) :demo.h/r)";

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
    format!("(deduce {} {body})", head.replace('N', number))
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
            "(concept (?t :h/least {:n (min ?x)}) (?t :n/z* _) (?t :h/i* ?x))
             (concept (?t :h/most {:n (max ?x)}) (?t :n/z* _) (?t :h/i* ?x))",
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
