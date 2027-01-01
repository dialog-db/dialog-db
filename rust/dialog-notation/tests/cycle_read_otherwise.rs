//! A rule of a cycle may read a relation as another type than the cycle
//! concludes it (#1630). It reads what it reads off a cycle, whichever way the
//! rules are written, in either order, and on a peer that pulled them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_repository::Download;

#[path = "support/session.rs"]
mod session;
use session::Notebook;
#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

const CLAIMS: &str = "(concept :n/e :the xyz.n/e :as text) (concept :n/i :the xyz.n/e :as integer)
    (concept :n/any :the xyz.n/e :as any) (concept :n/w :the xyz.n/w :as any)
    (concept :rule/quarantined :the dialog.rule/quarantined :as entity)";

const FACTS: &str = r#"(assert (id:1 :n/i* 5)) (assert (id:2 :n/e* "a")) (assert (id:1 :n/w* 7))"#;

#[dialog_common::test]
async fn it_reads_a_cycle_as_another_type_than_it_concludes() -> Result<()> {
    // The integers of `:n/w` are integers of `:n/i`, so the 7 is one, and the
    // text is none.
    let closing = ["?v", "(integer ?v)"]
        .map(|value| format!("(rule (deduce (?p :n/i* ?v)) (?p :n/w* {value}))"));
    let integers = ["(id:1 :n/i* 5)", "(id:1 :n/i* 7)"];
    let texts = [r#"(id:2 :n/e* "a")"#];
    // Each read typed by its concept, and where it is written.
    for (reads, every) in [
        // The text is handed on beside the 7, and the 5 is no text.
        (
            ["(?p :n/e* ?v)", "(?p :n/any* (text ?v))"],
            [r#"(id:1 :n/w* 7)"#, r#"(id:2 :n/w* "a")"#],
        ),
        // As the cycle concludes it, the 5 is, and the text isn't.
        (
            ["(?p :n/i* ?v)", "(?p :n/any* (integer ?v))"],
            ["(id:1 :n/w* 5)", "(id:1 :n/w* 7)"],
        ),
    ] {
        let reading = reads.map(|read| format!("(rule (deduce (?p :n/w* ?v)) {read})"));
        for (closing, reading) in closing.iter().zip(&reading) {
            for order in orders(&[FACTS, closing, reading]) {
                let (mut one, mut other) = Notebook::open_two().await?;
                one.submit(CLAIMS).await?;
                for document in &order {
                    one.submitted(document).await?;
                }
                let upstream = other.branch.set_upstream(&one.branch);
                upstream.perform(&other.operator).await?;
                let pull = other.branch.pull(Download::MinimalRanges);
                pull.perform(&other.operator).await?;
                other.submit(CLAIMS).await?;
                for (name, notebook) in [("here", &mut one), ("the peer", &mut other)] {
                    for (query, rows) in [
                        ("(select (?r :rule/quarantined* ?c))", &[][..]),
                        ("(select (?p :n/w* ?v))", &every),
                        ("(select (?p :n/i* ?v))", &integers),
                        ("(select (?p :n/e* ?v))", &texts),
                    ] {
                        let mut found = notebook.submitted(query).await?.0;
                        found.sort();
                        assert_eq!(found, rows, "{name}: {query} of {order:?}");
                    }
                }
            }
        }
    }
    Ok(())
}
