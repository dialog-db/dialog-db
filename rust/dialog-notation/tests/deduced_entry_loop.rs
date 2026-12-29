//! A loop of two rules, one of which reads the other's facts and asks that
//! they be deduced. The rows of a loop do not say whether a fact was, so the
//! rule that would close it is refused where it is saved, whichever of the two
//! it is, and every read answers by the other. Where a pull closes the loop,
//! one of them is set aside and reported. So it is of plain relations, and of a
//! collection's entry read by its relation's name.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_notation::live::Live;
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CLAIMS: &str = "(concept :list/entry :the app.list :as {text integer})
(concept :list/x :the app.list/x :as integer)
(concept :r/a :the app.r/a :as integer)
(concept :r/b :the app.r/b :as integer)
(concept :r/source :the app.r/source :as integer)
(concept :rule/quarantined :the dialog.rule/quarantined :as entity)";
const ASIDE: &str = "(select (?r :rule/quarantined* ?why))";

/// What `read` answers of `notebook` after each of `writes`, live, and with
/// them all, asked anew, which has to be the same.
async fn follows(notebook: &mut Notebook, writes: &[&str], read: &str) -> Result<Vec<String>> {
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
    assert_eq!(current, anew, "kept, and asked anew");
    Ok(anew)
}

/// Saves the rule of `rules` at `first`, is refused the other, and compares
/// what `read` answers after `writes` with `holds`.
async fn refused(
    rules: [&str; 2],
    first: usize,
    writes: &[&str],
    read: &str,
    holds: &[&str],
) -> Result<()> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CLAIMS).await?;
    notebook.submit(rules[first]).await?;
    let refused = notebook.submitted(rules[1 - first]).await;
    let refused = format!("{:#}", refused.err().context("the loop is refused")?);
    assert!(refused.contains("unkept"), "{refused}");
    assert_eq!(follows(&mut notebook, writes, read).await?, holds);
    let aside = notebook.submit(ASIDE).await?.0;
    assert_eq!(aside, Vec::<String>::new(), "nothing of it is written");
    Ok(())
}

/// Saves one of `rules` on each of two branches and pulls one into the other:
/// one of the two is set aside, and `read` answers after `writes` by the one
/// that stands, as `holds` has it for each.
async fn set_aside(
    rules: [&str; 2],
    first: usize,
    writes: &[&str],
    read: &str,
    holds: [&[&str]; 2],
) -> Result<()> {
    let (mut here, mut there) = Notebook::open_two().await?;
    here.submit(CLAIMS).await?;
    here.submit(rules[first]).await?;
    there.submit(CLAIMS).await?;
    there.submit(rules[1 - first]).await?;
    let env = here.operator.clone();
    here.branch
        .set_upstream(&there.branch)
        .perform(&env)
        .await?;
    here.branch
        .pull(Download::MinimalRanges)
        .perform(&env)
        .await?;
    let answered = follows(&mut here, writes, read).await?;
    assert!(holds.iter().any(|rows| answered == *rows), "{answered:?}");
    let aside = here.submit(ASIDE).await?.0;
    assert_eq!(aside.len(), 1, "{aside:?}");
    Ok(())
}

/// `y` holds what is deduced of `x`, and `x` what any entry holds.
#[dialog_common::test]
async fn it_closes_no_loop_that_asks_whether_an_entry_was_deduced() -> Result<()> {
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
    let copied = [&[r#"(l:1 :list/entry* {"x" 3})"#], &written[..]].concat();
    refused(rules, 0, &writes, read, &written).await?;
    refused(rules, 1, &writes, read, &copied).await?;
    for first in [0, 1] {
        set_aside(rules, first, &writes, read, [&written, &copied]).await?;
    }
    Ok(())
}

/// `a` holds what is deduced of `b`, and `b` what `a` holds, beside a rule
/// off the loop.
#[dialog_common::test]
async fn it_closes_no_loop_that_asks_whether_a_relation_was_deduced() -> Result<()> {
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
    let both = ["(r:1 :r/b* 3)", "(r:1 :r/b* 7)"];
    refused(rules, 0, &writes, read, &both[..1]).await?;
    refused(rules, 1, &writes, read, &both).await?;
    for first in [0, 1] {
        set_aside(rules, first, &writes, read, [&both[..1], &both]).await?;
    }
    Ok(())
}

/// Two entries deduced from each other, and a third from what is deduced of
/// the first: the rule that asks is off their loop, so it is saved in every
/// order, and answers what the loop has come to, live as anew.
#[dialog_common::test]
async fn it_answers_an_entry_that_asks_a_loop_of_two_others() -> Result<()> {
    let rules = [
        r#"(rule (deduce (?p :list/entry* {"x" ?v})) (?p :r/source* ?v))"#,
        r#"(rule (deduce (?p :list/entry* {"y" ?v})) (?p :list/entry* {"x" ?v}))"#,
        r#"(rule (deduce (?p :list/entry* {"x" ?v})) (?p :list/entry* {"y" ?v}))"#,
        r#"(deduce {:when #{(_ claim-many {:the :app.list/x :of ?p :is ?v :deduced true})}
                    :assert #{(?p :list/entry* {"z" ?v})}})"#,
    ];
    let writes = [
        "(assert (l:1 :r/source* 3))",
        r#"(assert (l:1 :list/entry* {"y" 4}))"#,
        "(assert (l:1 :list/x* 5))",
        "(retract (l:1 :r/source* 3))",
        "(assert (l:1 :r/source* 6))",
    ];
    for order in [[0, 1, 2, 3], [3, 2, 1, 0], [1, 3, 0, 2], [2, 0, 3, 1]] {
        let mut notebook = Notebook::open().await?;
        notebook.submit(CLAIMS).await?;
        for at in order {
            notebook.submit(rules[at]).await?;
        }
        let read = r#"(select (l:1 :list/entry* {"z" ?v}))"#;
        let rows = follows(&mut notebook, &writes, read).await?;
        let holds = [4, 5, 6].map(|v| format!(r#"(l:1 :list/entry* {{"z" {v}}})"#));
        assert_eq!(rows, holds, "{order:?}");
        assert_eq!(notebook.submit(ASIDE).await?.0, Vec::<String>::new());
    }
    Ok(())
}
