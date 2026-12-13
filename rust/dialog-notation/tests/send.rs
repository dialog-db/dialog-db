//! The futures of what an embedder awaits are `Send` on native, as a
//! server's route needs: an embedder spawns them on a multi-threaded
//! runtime, holding its own env. Each entry point here is spawned with
//! `tokio::spawn`, so a future that is not `Send`, or not `Send` for every
//! lifetime it borrows (rust-lang/rust#100013), fails to compile here, not
//! in an embedder.
//!
//! Native only: on wasm nothing is `Send` and nothing needs to be; the
//! same code runs there through `ConditionalSend`, which asks nothing,
//! and every test of `tests/apply.rs`, `tests/live.rs` and
//! `tests/left_out.rs` drives it.

#![cfg(not(target_arch = "wasm32"))]
#![allow(deprecated)]

use anyhow::{Result, anyhow};
use dialog_notation::live::Live;
use dialog_notation::store::Read;
use dialog_notation::{Analyzer, Checked, Step, answer, apply, check, stage};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::concept::descriptor::ConceptDescriptor;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::{Parameters, Term};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use tokio::task::JoinHandle;

type Operator = Peer<VolatileSpace, Session>;

/// What a write and a query of it make.
const DOCUMENT: &str = r#"
    (assert (xyz.todo/title of: todo:1 is: "Buy milk" as: :text cardinality: :one))
    (assert (xyz.todo/seen of: ?t is: true as: :boolean)
      (xyz.todo/title of: ?t is: ?title as: :text cardinality: :one))
    (select (xyz.todo/seen of: ?t is: ?s as: :boolean))
"#;

/// A select that gathers, so it is a `Selection` with a fold, and a
/// select of a view, so it is a `Subscription`.
const ASKED: &str = r#"
    (concept (task ?t title: ?title)
      (xyz.task/title of: ?t is: ?title as: :text cardinality: :one))
    (concept (task/tag ?t tag: ?g)
      (xyz.task/tag of: ?t is: ?g as: :text cardinality: :many))
    (query (task/card ?t is: ?card)
      (task ?t title: ?title)
      (task/tag ?t tag: (distinct ?tags))
      (is ?card {:title ?title :tags ?tags}))
    (select (task/card ?t is: ?card))
    (claim (:task/title text) :xyz.task/title)
    (claim (:task/row {:html any}) :xyz.task/row)
    (view (?t :task/row {:html ?row})
      (?t :task/title ?title)
      (?row = [:li ?title]))
    (select (?t :task/row {:html ?row}))
"#;

/// A branch, its session, and `text` checked with nothing refused.
async fn opened(text: &str) -> Result<(Operator, Branch, Checked)> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let checked = check(
        &mut Analyzer::new()?.with_policies(dialog_html::policies()),
        text,
    );
    if let Some(refused) = checked.refusals().next() {
        return Err(anyhow!("{text} is refused: {refused:?}"));
    }
    Ok((session, branch, checked))
}

/// Every `xyz.todo/title`, as `this` and `value`.
fn titles() -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": { "value": { "the": "xyz.todo/title", "as": "text:" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

/// Waits for `task`, a spawned future's answer.
async fn joined<T>(task: JoinHandle<Result<T>>) -> Result<T> {
    task.await?
}

/// `stage`, through a stack's transaction and a branch's, `answer` and
/// `apply`, each spawned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn it_stages_answers_and_applies_in_a_spawned_task() -> Result<()> {
    let (session, branch, checked) = opened(DOCUMENT).await?;
    let stack = branch.stack().perform(&session).await?;

    let staged = tokio::spawn({
        let (session, stack, checked) = (session.clone(), stack.clone(), checked.clone());
        async move {
            let (_, report) = stage(stack.transaction(), &checked, &session).await?;
            Ok(report.forms.len())
        }
    });
    assert_eq!(joined(staged).await?, 3);

    let staged = tokio::spawn({
        let (session, branch, checked) = (session.clone(), branch.clone(), checked.clone());
        async move {
            let (_, report) = stage(branch.transaction(), &checked, &session).await?;
            Ok(report.forms.len())
        }
    });
    assert_eq!(joined(staged).await?, 3);

    let applied = tokio::spawn({
        let (session, branch, checked) = (session.clone(), branch.clone(), checked.clone());
        async move {
            let applied = apply(&branch, &checked, &session).await?;
            Ok(applied.answers.forms.len())
        }
    });
    assert_eq!(joined(applied).await?, 1);

    let answered = tokio::spawn({
        let (session, branch, checked) = (session.clone(), branch.clone(), checked.clone());
        async move { Ok(answer(&branch, &checked, &session).await.forms.len()) }
    });
    assert_eq!(joined(answered).await?, 1);
    Ok(())
}

/// `Read::read` of a branch, a stack and both transactions, each spawned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn it_reads_each_store_in_a_spawned_task() -> Result<()> {
    let (session, branch, checked) = opened(DOCUMENT).await?;
    apply(&branch, &checked, &session).await?;
    let stack = branch.stack().perform(&session).await?;

    let read = tokio::spawn({
        let (session, branch) = (session.clone(), branch.clone());
        async move { Ok(branch.read(titles()?, &[], &session).await?.rows.len()) }
    });
    assert_eq!(joined(read).await?, 1);

    let read = tokio::spawn({
        let (session, stack) = (session.clone(), stack.clone());
        async move { Ok(stack.read(titles()?, &[], &session).await?.rows.len()) }
    });
    assert_eq!(joined(read).await?, 1);

    let read = tokio::spawn({
        let (session, branch) = (session.clone(), branch.clone());
        async move {
            let transaction = branch.transaction();
            Ok(transaction.read(titles()?, &[], &session).await?.rows.len())
        }
    });
    assert_eq!(joined(read).await?, 1);

    let read = tokio::spawn({
        let (session, stack) = (session.clone(), stack.clone());
        async move {
            let transaction = stack.transaction();
            Ok(transaction.read(titles()?, &[], &session).await?.rows.len())
        }
    });
    assert_eq!(joined(read).await?, 1);
    Ok(())
}

/// `Live`'s one-shot reads, `select` and `once`, and the polls of a
/// standing select and a watched view, each spawned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn it_reads_and_polls_live_in_a_spawned_task() -> Result<()> {
    let (session, branch, checked) = opened(ASKED).await?;
    let selection = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Select(selection) => Some((**selection).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow!("a select that gathers: {:?}", checked.steps()))?;
    let subscription = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow!("a view: {:?}", checked.steps()))?;
    let live = Live::new(branch.clone());

    let selected = tokio::spawn({
        let (session, live, selection) = (session.clone(), live.clone(), selection.clone());
        async move { Ok(live.select(&selection, &session).await?.len()) }
    });
    joined(selected).await?;

    let rendered = tokio::spawn({
        let (session, live, subscription) = (session.clone(), live.clone(), subscription.clone());
        async move {
            live.once(&subscription, &dialog_html::policies(), &session)
                .await?;
            Ok(())
        }
    });
    joined(rendered).await?;

    let polled = tokio::spawn({
        let (session, live, selection) = (session.clone(), live.clone(), selection.clone());
        async move {
            let mut standing = live.standing(selection)?;
            standing.poll(&session).await?;
            Ok(())
        }
    });
    joined(polled).await?;

    let watched = tokio::spawn({
        let (session, live, subscription) = (session.clone(), live.clone(), subscription.clone());
        async move {
            let mut watched = live.watch(&subscription)?;
            watched.poll(&session).await?;
            Ok(())
        }
    });
    joined(watched).await?;
    Ok(())
}
