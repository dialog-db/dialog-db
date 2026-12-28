//! A chain of concepts, each reading the next, answers however deep it
//! is: there is no nesting limit. Two hundred concepts deep, with no
//! cycle, the last answers what the first reads, through a select, a
//! view kept live, a branch opened again, and when the chain arrives
//! from a peer, on the volatile provider and the filesystem one.

#![allow(deprecated)]

use anyhow::Result;
use dialog_html::StringHost;
use dialog_notation::apply::Writer;
use dialog_notation::compiler::check;
use dialog_notation::{Analyzer, apply};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// How many concepts the chain holds, each reading the one before.
const DEPTH: usize = 200;

/// The relation the chain starts from, and the fact it holds.
const BASE: &str = r#"
(concept :chain/base :the xyz.chain/base :as text)
(assert (node:a :chain/base "one"))
"#;

/// A relation nothing in the chain touches.
const UNRELATED: &str = r#"
(concept :note/body :the xyz.note/body :as text)
(assert (note:a :note/body "kept"))
"#;

/// The concepts of the chain: `c0` reads the base, and each `cN` reads
/// `c(N-1)`.
fn chain() -> String {
    let mut text = String::new();
    for at in 0..DEPTH {
        let premise = match at {
            0 => "(?x :chain/base ?v)".to_string(),
            _ => format!("(?x :chain/c{}* {{:v ?v}})", at - 1),
        };
        text.push_str(&format!(
            "(concept :chain/c{at} :the xyz.chain/c{at} :as {{:v any}})
             (rule (deduce (?x :chain/c{at}* {{:v ?v}}))\n  {premise})\n"
        ));
    }
    text
}

/// The select of the chain's last concept.
fn last() -> String {
    format!("(select (?x :chain/c{}* {{:v ?v}}))", DEPTH - 1)
}

/// The row the chain's last concept answers for `value`.
fn row(value: &str) -> String {
    format!(r#"(node:a :chain/c{}* {{:v "{value}"}})"#, DEPTH - 1)
}

/// Every row the selects of `text` answer on `branch`, as text, sorted;
/// a refusal or a diagnostic is an error.
async fn answers<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    text: &str,
) -> Result<Vec<String>> {
    let checked = check(analyzer, text);
    if let Some(refused) = checked.refusals().next() {
        anyhow::bail!("{text} was refused: {}", refused.message);
    }
    let applied = apply(analyzer, branch, &checked, operator).await?;
    anyhow::ensure!(applied.diagnostics.is_empty(), "{:?}", applied.diagnostics);
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        let answered = form.answered?;
        rows.extend(answered.iter().map(ToString::to_string));
    }
    rows.sort();
    Ok(rows)
}

/// The chain answers through a select, through a view kept live as the
/// base changes, and through `reopened`, the branch opened again.
async fn answers_however_deep<E: Writer>(
    branch: &Branch,
    operator: &E,
    reopened: impl AsyncFn() -> Result<Branch>,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    for text in [UNRELATED, BASE, chain().as_str()] {
        answers(&mut analyzer, branch, operator, text).await?;
    }
    assert_eq!(
        answers(&mut analyzer, branch, operator, &last()).await?,
        [row("one")],
        "a select of the chain's last concept answers"
    );

    answers(
        &mut analyzer,
        branch,
        operator,
        &format!(
            r#"(concept :chain/shown :the xyz.chain/shown :as {{:html any}})
               (view/html (?x :chain/shown [:ul ... (distinct [:li ?v])])
                 (?x :chain/base _)
                 (?x :chain/c{}* {{:v ?v}}))"#,
            DEPTH - 1
        ),
    )
    .await?;
    let checked = check(&analyzer, "(select (node:a :chain/shown {:html ?p}))");
    analyzer.applied(&checked);
    let subscription = checked
        .steps()
        .iter()
        .find_map(|step| match step {
            dialog_notation::Step::Subscribed(subscription) => Some((**subscription).clone()),
            _ => None,
        })
        .ok_or_else(|| anyhow::anyhow!("no subscription: {:?}", checked.steps()))?;
    let mut leveled = dialog_notation::live::Live::new(branch.clone()).watch(&subscription)?;
    let mut mount = dialog_notation::view::mount::Mount::new(leveled.chains().to_vec())?;
    let places = dialog_notation::view::places::Places::shaped(
        &subscription.shaped,
        &dialog_html::policies(),
    )?;
    let mut html = dialog_html::HtmlMount::new(StringHost::default(), places)?;
    for (change, expected) in [
        (None, "<ul><li>one</li></ul>"),
        (
            Some(r#"(assert (node:a :chain/base "two"))"#),
            "<ul><li>two</li></ul>",
        ),
    ] {
        if let Some(change) = change {
            answers(&mut analyzer, branch, operator, change).await?;
        }
        branch.refresh(operator).await?;
        let edits = mount.apply(leveled.poll(operator).await?)?;
        html.apply(&edits)?;
        assert_eq!(html.host().html(), expected, "the view after {change:?}");
    }

    let branch = reopened().await?;
    assert_eq!(
        answers(&mut analyzer, &branch, operator, &last()).await?,
        [row("two")],
        "the branch opened again answers"
    );
    assert_eq!(
        answers(
            &mut analyzer,
            &branch,
            operator,
            "(select (?n :note/body ?b))"
        )
        .await?,
        [r#"(note:a :note/body "kept")"#],
        "an unrelated read answers as before"
    );
    Ok(())
}

/// The chain installed on `other` and pulled into `main` as a peer's
/// data: the replica answers through it, and the unrelated read as
/// before.
async fn answers_from_a_peer<E: Writer + dialog_repository::PullEnv>(
    main: &Branch,
    other: &Branch,
    operator: &E,
) -> Result<()> {
    let mut analyzer = Analyzer::new()?.with_policies(dialog_html::policies());
    answers(&mut analyzer, main, operator, UNRELATED).await?;
    answers(&mut analyzer, other, operator, BASE).await?;
    answers(&mut analyzer, other, operator, &chain()).await?;
    main.set_upstream(other).perform(operator).await?;
    main.pull(dialog_repository::Download::MinimalRanges)
        .perform(operator)
        .await?;
    assert_eq!(
        answers(&mut analyzer, main, operator, &last()).await?,
        [row("one")],
        "the chain a peer wrote answers"
    );
    assert_eq!(
        answers(&mut analyzer, main, operator, "(select (?n :note/body ?b))").await?,
        [r#"(note:a :note/body "kept")"#],
        "an unrelated read answers as before"
    );
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn a_chain_of_concepts_answers_however_deep_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    answers_however_deep(&branch, &operator, async || {
        Ok(repo.branch("main").open().perform(&operator).await?)
    })
    .await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a peer is kept in IndexedDB and OPFS, and the web run of
/// `a_chain_of_concepts_answers_however_deep_on_a_volatile_branch`
/// pins the same chain there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_chain_of_concepts_answers_however_deep_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, repo) = filesystem::repository(root.path()).await?;
    let branch = repo.branch("main").open().perform(&operator).await?;
    answers_however_deep(&branch, &operator, async || {
        Ok(repo.branch("main").open().perform(&operator).await?)
    })
    .await
}

/// A chain a peer wrote, on the volatile provider.
#[dialog_common::test]
async fn a_chain_of_concepts_a_peer_wrote_answers_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let main = repo.branch("main").open().perform(&operator).await?;
    let other = repo.branch("other").open().perform(&operator).await?;
    answers_from_a_peer(&main, &other, &operator).await
}

/// A chain a peer wrote, on the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a peer is kept in IndexedDB and OPFS, and the web run of
/// `a_chain_of_concepts_a_peer_wrote_answers_on_a_volatile_branch` pins
/// the same chain there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_chain_of_concepts_a_peer_wrote_answers_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, repo) = filesystem::repository(root.path()).await?;
    let main = repo.branch("main").open().perform(&operator).await?;
    let other = repo.branch("other").open().perform(&operator).await?;
    answers_from_a_peer(&main, &other, &operator).await
}

/// A session on a peer kept on the filesystem.
#[cfg(not(target_arch = "wasm32"))]
#[path = "support/filesystem.rs"]
mod filesystem;
