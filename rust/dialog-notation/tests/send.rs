//! Staging and answering a document run in a future that is `Send` on
//! native, as a server's route needs: an embedder spawns them on a
//! multi-threaded runtime, holding its own env.
//!
//! Native only: on wasm nothing is `Send` and nothing needs to be; the
//! same code runs there through `ConditionalSend`, which asks nothing,
//! and every test of `tests/apply.rs` and `tests/left_out.rs` drives it.

#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::Result;
use dialog_notation::{Analyzer, answer, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};

/// What a write and a query of it make.
const DOCUMENT: &str = r#"
    (assert (xyz.todo/title of: todo:1 is: "Buy milk" as: :text cardinality: :one))
    (assert (xyz.todo/seen of: ?t is: true as: :boolean)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
    (select (xyz.todo/seen of: ?t is: ?s as: :boolean))
"#;

/// A document staged through a stack's transaction and through a
/// branch's, and answered, each inside a spawned task: the future must be
/// `Send` and own what it holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn it_stages_and_answers_in_a_spawned_task() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let stack = branch.stack().perform(&session).await?;
    let checked = check(&mut Analyzer::new()?, DOCUMENT);
    assert!(
        checked.refusals().next().is_none(),
        "{:?}",
        checked.diagnostics()
    );

    let staged = tokio::spawn({
        let (session, stack, checked) = (session.clone(), stack.clone(), checked.clone());
        async move {
            let (_, report) = stage(stack.transaction(), &checked, &session).await?;
            Ok::<_, anyhow::Error>(report.forms.len())
        }
    });
    assert_eq!(staged.await??, 3);

    let staged = tokio::spawn({
        let (session, branch, checked) = (session.clone(), branch.clone(), checked.clone());
        async move {
            let (_, report) = stage(branch.transaction(), &checked, &session).await?;
            Ok::<_, anyhow::Error>(report.forms.len())
        }
    });
    assert_eq!(staged.await??, 3);

    let answered = tokio::spawn({
        let (session, branch, checked) = (session.clone(), branch.clone(), checked.clone());
        async move { answer(&branch, &checked, &session).await.forms.len() }
    });
    assert_eq!(answered.await?, 1);
    Ok(())
}
