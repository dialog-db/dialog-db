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
use dialog_notation::compiler::check;
use dialog_notation::live::Live;
use dialog_notation::store::Read;
use dialog_notation::{Analyzer, Checked, Step, answer, apply, stage};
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
    (concept :todo/title :the xyz.todo/title :as text)
    (concept :todo/seen :the xyz.todo/seen :as boolean)
    (assert (todo:1 :todo/title "Buy milk"))
    (induce {:when   #{(?t :todo/title ?title) (unless (?t :todo/seen _))}
             :assert #{(?t :todo/seen true)}})
    (?t :todo/seen ?s)
"#;

/// A select of a concept joined to a fact, so it is a `Query` with a
/// rule of its own, and a select of a view, so it is a `Subscription`.
const ASKED: &str = r#"
    (concept :task/title :the xyz.task/title :as text)
    (concept :task/named :the xyz.task/named :as text)
    (rule (deduce (?t :task/named ?title)) (?t :task/title ?title))
    (query (deduce (my:row :my/row* {:t ?t :n ?n})) (?t :task/named ?n) (?t :task/title ?n))
    (concept :task/row :the xyz.task/row :as {:html any})
    (view/html (?t :task/row ?row)
      (?t :task/title ?title)
      (?row = [:li ?title]))
    (?t :task/row {:html ?row})
"#;

/// A branch, its session, and `text` checked with nothing refused.
async fn opened(text: &str) -> Result<(Operator, Branch, Analyzer, Checked)> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    let checked = check(&analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        return Err(anyhow!("{text} is refused: {refused:?}"));
    }
    Ok((session, branch, analyzer, checked))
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
    let (session, branch, analyzer, checked) = opened(DOCUMENT).await?;
    let stack = branch.stack().perform(&session).await?;

    let staged = tokio::spawn({
        let (session, stack, checked) = (session.clone(), stack.clone(), checked.clone());
        let analyzer = analyzer.clone();
        async move {
            let (_, report) = stage(stack.transaction(), &analyzer, &checked, &session).await?;
            Ok(report.forms.len())
        }
    });
    assert_eq!(joined(staged).await?, 5);

    let staged = tokio::spawn({
        let (session, branch, checked) = (session.clone(), branch.clone(), checked.clone());
        let analyzer = analyzer.clone();
        async move {
            let (_, report) = stage(branch.transaction(), &analyzer, &checked, &session).await?;
            Ok(report.forms.len())
        }
    });
    assert_eq!(joined(staged).await?, 5);

    let applied = tokio::spawn({
        let (session, branch, checked) = (session.clone(), branch.clone(), checked.clone());
        let mut analyzer = analyzer.clone();
        async move {
            let applied = apply(&mut analyzer, &branch, &checked, &session).await?;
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
    let (session, branch, mut analyzer, checked) = opened(DOCUMENT).await?;
    apply(&mut analyzer, &branch, &checked, &session).await?;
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
    let (session, branch, _, checked) = opened(ASKED).await?;
    let select = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            Step::Query(query) => Some((**query).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow!("a select of a concept: {:?}", checked.steps()))?;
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
        let (session, live, select) = (session.clone(), live.clone(), select.clone());
        async move { Ok(live.select(&select, &session).await?.len()) }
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
        let (session, live, select) = (session.clone(), live.clone(), select.clone());
        async move {
            let mut standing = live.standing(select)?;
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
