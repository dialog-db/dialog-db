//! What a new entry of a list costs a live query that shows a part of the
//! list: the rows of the one message it names, however long the list is and
//! however much of it is shown.
//!
//! A change of an entry is answered by asking for the message's row again,
//! and that asks under which keys the list holds the message. The claims of
//! the list answer it, and so do the claims of the message, which are few.

use anyhow::{Context as _, Result};
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, Step};

#[path = "support/session.rs"]
mod session;
use session::Notebook;

const CONCEPTS: &str = "
    (concept :l/log :the eg.l.log :as {text entity})
    (concept :m/text :the eg.m/text :as text)
    (concept :m/number :the eg.m/number :as integer)
    (concept :p/from :the eg.p/from :as text)
    (concept :o/row :the xyz.o/row :as {:t text :n integer})
";

/// The messages of the list from the key that a fact holds, as a page keeps
/// the place it was scrolled to.
const SHOWN: &str = "
    (rule (deduce (?m :o/row* {:t ?t :n ?n}))
      (page:1 :p/from ?from)
      (log:0 :l/log {?key ?m})
      (?key >= ?from)
      (?m :m/text ?t)
      (?m :m/number ?n))
";

/// The facts of a message, and its entry in the list.
fn message(at: usize) -> String {
    format!(
        r#"(assert (m:{at} :m/text "t{at}")) (assert (m:{at} :m/number {at}))
           (assert (log:0 :l/log {{"k{at:05}" m:{at}}}))"#
    )
}

/// The rows that a live query reads for each of three new messages, where it
/// shows the last `shown` of `listed`.
async fn reads(listed: usize, shown: usize) -> Result<Vec<usize>> {
    let mut notebook = Notebook::open().await?;
    notebook.submit(CONCEPTS).await?;
    for start in (0..listed).step_by(200) {
        let messages: Vec<String> = (start..listed.min(start + 200)).map(message).collect();
        notebook.submit(&messages.join("\n")).await?;
    }
    let from = listed - shown;
    notebook
        .submit(&format!(
            r#"(assert (page:1 :p/from "k{from:05}")) {SHOWN}"#
        ))
        .await?;

    let asked = format!("{CONCEPTS} (select (?m :o/row* {{:t ?t :n ?n}}))");
    let checked = check(&Analyzer::new()?, &asked);
    assert_eq!(checked.refusals().next(), None);
    let query = checked.steps().iter().find_map(|step| match step {
        Step::Query(query) => Some((**query).clone()),
        _ => None,
    });
    let query = query.context("a select")?;
    for rule in query.laid.iter().chain(&query.rule) {
        notebook.branch.overlay().assert(rule)?;
    }
    let mut live = notebook.branch.subscribe(query.select.clone()).counting();
    live.poll(&notebook.operator).await?;
    assert_eq!(live.results().len(), shown);

    let mut reads = Vec::new();
    for new in 0..3 {
        notebook.submit(&message(listed + new)).await?;
        let before = live.rows_read().context("counted")?;
        live.poll(&notebook.operator).await?;
        reads.push(live.rows_read().context("counted")? - before);
        assert_eq!(live.results().len(), shown + new + 1);
    }
    Ok(reads)
}

/// Before the claims of the message were read beside those of the list, each
/// new message read every entry of the list: 405 rows for the first of these.
#[dialog_common::test]
async fn it_reads_the_same_rows_for_a_new_entry_whatever_a_live_window_holds() -> Result<()> {
    let first = reads(400, 2).await?;
    assert!(first.iter().all(|rows| *rows < 80), "{first:?}");
    for (listed, shown) in [(400, 100), (1_600, 2)] {
        assert_eq!(reads(listed, shown).await?, first, "{shown} of {listed}");
    }
    Ok(())
}
