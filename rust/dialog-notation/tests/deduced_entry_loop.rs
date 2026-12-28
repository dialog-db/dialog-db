//! A loop of two rules, one of which reads the other's facts and asks that
//! they be deduced. The rows of a loop do not say whether a fact was, so the
//! rule saved last is set aside and reported, and every read answers by the
//! other: of plain relations, and of a collection's entry read by its
//! relation's name.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_notation::live::Live;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :list/entry :the app.list :as {text integer})
(concept :list/x :the app.list/x :as integer)
(concept :r/a :the app.r/a :as integer)
(concept :r/b :the app.r/b :as integer)
(concept :r/source :the app.r/source :as integer)
(concept :rule/quarantined :the dialog.rule/quarantined :as entity)";

/// Saves `rules` in `order`, writes each of `writes`, and compares what
/// `read` answers after them all, anew and live, with `holds`.
async fn answers(
    rules: [&str; 2],
    order: [usize; 2],
    writes: &[&str],
    read: &str,
    holds: &[&str],
) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    for at in order {
        notebook.submit(rules[at]).await?;
    }
    let env = notebook.operator.clone();
    let mut kept = Live::new(notebook.branch.clone()).standing(notebook.select(read)?)?;
    let mut current = Vec::new();
    for write in writes {
        notebook.submit(write).await?;
        if let Some(rows) = kept.poll(&env).await? {
            current = rows.iter().map(ToString::to_string).collect();
        }
    }
    let mut anew = notebook.submit(read).await?.0;
    anew.sort();
    current.sort();
    assert_eq!(anew, holds, "{order:?}");
    assert_eq!(current, holds, "kept, {order:?}");
    let aside = "(select (?r :rule/quarantined* ?why))";
    let aside = notebook.submit(aside).await?.0;
    assert_eq!(aside.len(), 1, "{order:?}: {aside:?}");
    Ok(())
}

/// `y` holds what is deduced of `x`, and `x` what any entry holds.
#[dialog_common::test]
async fn it_sets_aside_a_loop_that_asks_whether_an_entry_was_deduced() -> Result<()> {
    let rules = [
        r#"(deduce {:when #{(_ claim-many {:the :app.list/x :of ?p :is ?v :deduced true})}
                    :assert #{(?p :list/entry* {"y" ?v})}})"#,
        r#"(rule (deduce (?p :list/entry* {"x" ?v})) (?p :list/entry* {?k ?v}))"#,
    ];
    let writes = [
        r#"(assert (l:1 :list/entry* {"z" 3}))"#,
        "(assert (l:1 :list/x* 5))",
    ];
    let read = "(select (l:1 :list/entry* {?k ?v}))";
    let written = [
        r#"(l:1 :list/entry* {"x" 5})"#,
        r#"(l:1 :list/entry* {"z" 3})"#,
    ];
    answers(rules, [0, 1], &writes, read, &written).await?;
    let copied = [&[r#"(l:1 :list/entry* {"x" 3})"#], &written[..]].concat();
    answers(rules, [1, 0], &writes, read, &copied).await
}

/// `a` holds what is deduced of `b`, and `b` what `a` holds, beside a rule
/// off the loop.
#[dialog_common::test]
async fn it_sets_aside_a_loop_that_asks_whether_a_relation_was_deduced() -> Result<()> {
    let rules = [
        "(deduce {:when #{(_ claim-many {:the :app.r/b :of ?p :is ?v :deduced true})}
                  :assert #{(?p :r/a* ?v)}})",
        "(rule (deduce (?p :r/b* ?v)) (?p :r/a* ?v))",
    ];
    let writes = [
        "(rule (deduce (?p :r/b* ?v)) (?p :r/source* ?v))",
        "(assert (r:1 :r/source* 3))",
        "(assert (r:1 :r/a* 7))",
    ];
    let read = "(select (r:1 :r/b* ?v))";
    answers(rules, [0, 1], &writes, read, &["(r:1 :r/b* 3)"]).await?;
    let both = ["(r:1 :r/b* 3)", "(r:1 :r/b* 7)"];
    answers(rules, [1, 0], &writes, read, &both).await
}
