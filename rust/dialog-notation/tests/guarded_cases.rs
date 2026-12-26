//! A rule that writes a variable into a claim that lists its cases concludes
//! those cases alone (#1257): what it reads may gain a case after the rule is
//! written, through a second claim of the attribute or a second definition of
//! a concept, here or from a peer, and it is not concluded.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;

#[path = "support/session.rs"]
mod session;
use session::Notebook;
#[path = "support/spellings.rs"]
mod spellings;
use spellings::orders;

const CLAIMS: &str = "(claim (:c/s [:done :todo]) :xyz.c/s)
    (claim (:c/wide [:done :huge]) :xyz.c/wide)
    (claim (:out/s* [:done :todo]) :xyz.out/s)
    (assert (c:1 :c/s :done))
    (assert (c:2 :c/wide :huge))";

/// What gives the rule's read a case its target does not list, and the rule.
const PROGRAMS: [(&str, &str); 2] = [
    (
        "(claim (:c/other [:done :huge]) :xyz.c/s) (assert (c:2 :c/other :huge))",
        "(deduce (?t :out/s* ?v) (?t :c/s ?v))",
    ),
    (
        "(concept (?x :k/w* ?v) (?x :c/wide ?v))",
        "(concept (?x :k/w* ?v) (?x :c/s ?v)) (deduce (?t :out/s* ?v) (?t :k/w* ?v))",
    ),
];

const READ: &str = "(select (?t :out/s* ?v))";

/// Whichever comes first, the listed case alone is concluded.
#[dialog_common::test]
async fn it_concludes_no_case_its_target_does_not_list_in_any_order() -> Result<()> {
    let mut wrong = Vec::new();
    for (wider, rule) in PROGRAMS {
        for order in orders(&[wider, rule]) {
            let mut notebook = Notebook::open().await?;
            notebook.submit(CLAIMS).await?;
            let mut said = Vec::new();
            for document in &order {
                if let Err(refused) = notebook.submitted(document).await {
                    said.push(format!("{refused:#}"));
                }
            }
            let rows = notebook.submitted(READ).await?.0;
            if rows != ["(c:1 :out/s* :done)"] || !said.is_empty() {
                wrong.push(format!("{order:?}: {rows:?} {said:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// As a peer: what widens the read comes by a sync, before the rule and
/// after it.
#[dialog_common::test]
async fn it_concludes_no_case_a_peer_widens_its_read_by() -> Result<()> {
    let mut wrong = Vec::new();
    for (wider, rule) in PROGRAMS {
        for first in [true, false] {
            let (mut here, mut peer) = Notebook::open_two().await?;
            peer.submit(CLAIMS).await?;
            peer.submit(wider).await?;
            here.submit(CLAIMS).await?;
            if first {
                here.submit(rule).await?;
            }
            here.branch
                .set_upstream(&peer.branch)
                .perform(&here.operator)
                .await?;
            here.branch
                .pull(dialog_repository::Download::MinimalRanges)
                .perform(&here.operator)
                .await?;
            if !first {
                here.submit(rule).await?;
            }
            let rows = here.submitted(READ).await?.0;
            if rows != ["(c:1 :out/s* :done)"] {
                wrong.push(format!("{rule}, the rule first: {first}: {rows:?}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}
