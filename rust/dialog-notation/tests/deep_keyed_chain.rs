//! A chain of keyed reads answers however deep it is: two hundred keyed
//! collections, each concluded by a stored rule reading the one before
//! by a variable key, answer at the end what the first holds, through a
//! select, a view kept live, a branch opened again, and when the chain
//! arrives from a peer, on the volatile provider and the filesystem one
//! (criterion 13 of milestone 1; `deep_chain.rs` pins the same for a
//! chain of plain concepts).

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

/// How many collections the chain holds, each read by the rule
/// concluding the next.
const DEPTH: usize = 200;

/// The collection the chain starts from, and the entry written there.
const BASE: &str = r#"
(concept :chain/base :the xyz.chain/base :as text)
(assert (node:a :chain/base "x"))
(concept :k0/item :the xyz.k0.item :as {text text})
(assert (node:a :k0/item* {"x" "one"}))
"#;

/// A relation nothing in the chain touches.
const UNRELATED: &str = r#"
(concept :note/body :the xyz.note/body :as text)
(assert (note:a :note/body "kept"))
"#;

/// The collections of the chain: `k0` written, and each `kN` concluded
/// by a stored rule reading `k(N-1)` by a variable key.
fn chain() -> String {
    let mut text = String::new();
    for at in 1..DEPTH {
        text.push_str(&format!(
            "(concept :k{at}/item :the xyz.k{at}.item :as {{text text}})\n(rule (deduce (?l :k{at}/item* {{?k ?v}}))\n  (?l :k{}/item* {{?k ?v}}))\n",
            at - 1
        ));
    }
    text
}

/// The select of the chain's last collection.
fn last() -> String {
    format!("(select (?l :k{}/item* {{?k ?v}}))", DEPTH - 1)
}

/// The row the chain's last collection answers for `value`.
fn row(value: &str) -> String {
    format!(r#"(node:a :k{}/item* {{"x" "{value}"}})"#, DEPTH - 1)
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
                 (?x :k{}/item* {{"x" ?v}}))"#,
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
            Some(
                r#"(retract (node:a :k0/item* {"x" "one"}))
                   (assert (node:a :k0/item* {"x" "two"}))"#,
            ),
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
async fn a_chain_of_keyed_reads_answers_however_deep_on_a_volatile_branch() -> Result<()> {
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
/// `a_chain_of_keyed_reads_answers_however_deep_on_a_volatile_branch`
/// pins the same chain there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_chain_of_keyed_reads_answers_however_deep_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, repo) = filesystem::repository(root.path()).await?;
    let branch = repo.branch("main").open().perform(&operator).await?;
    answers_however_deep(&branch, &operator, async || {
        Ok(repo.branch("main").open().perform(&operator).await?)
    })
    .await
}

/// A keyed chain a peer wrote, on the volatile provider.
#[dialog_common::test]
async fn a_chain_of_keyed_reads_a_peer_wrote_answers_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let main = repo.branch("main").open().perform(&operator).await?;
    let other = repo.branch("other").open().perform(&operator).await?;
    answers_from_a_peer(&main, &other, &operator).await
}

/// A keyed chain a peer wrote, on the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a peer is kept in IndexedDB and OPFS, and the web run of
/// `a_chain_of_keyed_reads_a_peer_wrote_answers_on_a_volatile_branch` pins
/// the same chain there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_chain_of_keyed_reads_a_peer_wrote_answers_on_a_filesystem_branch() -> Result<()> {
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
