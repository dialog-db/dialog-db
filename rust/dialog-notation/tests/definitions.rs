//! Definitions kept on the branch: what a document defines is read back
//! by an analyzer that never saw the document
//! (`design/macros/definitions-on-the-branch.md`, sections 10 and 12).
//!
//! The harness the pieces share: a fresh analyzer on the same branch, a
//! second replica that pulls, and two replicas that bind one name and
//! signature concurrently. Every test here fails until pieces 2 (writing
//! a definition) and 3 (analysis from the stack) land. It lives on its own
//! branch, `definitions/harness`, so the tree's default run stays green
//! until then; it is not `#[ignore]`d.
//!
//! The second replica is a second branch of the same repository, pulling
//! from the first with `set_upstream`. No helper this crate's tests reach
//! connects two peers without a provisioned server: `dialog-repository`'s
//! `connect` is its own tests' alone, and needs a site address.

use anyhow::Result;
use dialog_notation::apply::Writer;
use dialog_notation::{Analyzer, Answer, ApplyError, apply, check};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_repository::Branch;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

/// A concept of to-dos, defined by one document.
const TODO: &str = r#"
    (concept (todo ?t title: ?x)
      (xyz.todo/title of: ?t is: ?x as: :text cardinality: :one))"#;

/// The same name and signature, defined another way: its field typed
/// otherwise and read from another attribute.
const TODO_OTHER: &str = r#"
    (concept (todo ?t title: ?x)
      (xyz.todo.other/title of: ?t is: ?x as: :text cardinality: :one))"#;

/// A fresh analyzer, as an embedder opening the branch has: it has read
/// nothing.
pub fn fresh() -> Result<Analyzer> {
    Ok(Analyzer::new()?.with_policies(dialog_html::policies()))
}

/// A document applied to `branch` through `analyzer`, and its answers as
/// text, sorted.
pub async fn submit<E: Writer>(
    analyzer: &mut Analyzer,
    branch: &Branch,
    operator: &E,
    text: &str,
) -> Result<Vec<String>, ApplyError> {
    let checked = check(analyzer, text);
    let applied = apply(branch, &checked, operator).await?;
    let mut rows = Vec::new();
    for form in applied.answers.forms {
        if let Ok(Answer::Rows(answered)) = form.answered {
            rows.extend(answered.iter().map(ToString::to_string));
        }
    }
    rows.sort();
    Ok(rows)
}

/// The operator of a volatile peer's session.
type Operator =
    dialog_peer::Peer<dialog_storage::provider::storage::VolatileSpace, dialog_peer::Session>;

/// Two branches of one repository, one operator: `here` and `there`.
pub struct Replicas {
    pub operator: Operator,
    pub here: Branch,
    pub there: Branch,
}

impl Replicas {
    /// Two fresh branches, on the volatile provider.
    pub async fn open() -> Result<Self> {
        let (operator, peer) = test_session_with_peer().await;
        let repo = test_repo(&operator, &peer).await;
        let here = repo.branch("main").open().perform(&operator).await?;
        let there = repo.branch("other").open().perform(&operator).await?;
        Ok(Self {
            operator,
            here,
            there,
        })
    }

    /// `into` pulls from `from`, merging what `from` holds.
    pub async fn pull(&self, into: &Branch, from: &Branch) -> Result<()> {
        into.set_upstream(from).perform(&self.operator).await?;
        into.pull(dialog_repository::Download::MinimalRanges)
            .perform(&self.operator)
            .await?;
        Ok(())
    }
}

/// What a fresh analyzer on `branch` asks of the to-dos: answered only
/// if it resolved `todo` from what the branch holds.
async fn asked<E: Writer>(branch: &Branch, operator: &E) -> Result<Vec<String>> {
    Ok(submit(
        &mut fresh()?,
        branch,
        operator,
        "(select (todo ?t title: ?x))",
    )
    .await?)
}

/// What one analyzer defines and writes, an analyzer that never saw the
/// definition reads: it resolves `todo` from the branch.
async fn fresh_analyzer_answers<E: Writer>(branch: &Branch, operator: &E) -> Result<()> {
    let mut writer = fresh()?;
    submit(
        &mut writer,
        branch,
        operator,
        &format!(r#"{TODO} (assert (todo todo:1 title: "milk"))"#),
    )
    .await?;
    assert_eq!(
        asked(branch, operator).await?,
        vec![r#"(xyz.todo todo:1 title: "milk")"#],
        "a fresh analyzer resolves the stored definition"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_answers_through_a_fresh_analyzer_on_a_volatile_branch() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    let repo = test_repo(&operator, &peer).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    fresh_analyzer_answers(&branch, &operator).await
}

/// On the filesystem provider. Native only: in the browser a peer is kept
/// in IndexedDB and OPFS, and the web run of
/// `it_answers_through_a_fresh_analyzer_on_a_volatile_branch` pins it
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_answers_through_a_fresh_analyzer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (operator, branch) = support::filesystem::branch(root.path()).await?;
    fresh_analyzer_answers(&branch, &operator).await
}

/// A replica that pulls a definition and the facts written under it
/// answers through a fresh analyzer: the definition syncs as any fact.
#[dialog_common::test]
async fn it_answers_on_a_replica_after_a_pull() -> Result<()> {
    let replicas = Replicas::open().await?;
    submit(
        &mut fresh()?,
        &replicas.here,
        &replicas.operator,
        &format!(r#"{TODO} (assert (todo todo:1 title: "milk"))"#),
    )
    .await?;
    replicas.pull(&replicas.there, &replicas.here).await?;
    assert_eq!(
        asked(&replicas.there, &replicas.operator).await?,
        vec![r#"(xyz.todo todo:1 title: "milk")"#]
    );
    Ok(())
}

/// Two replicas bind one name and signature, each its own way, and each
/// pulls the other's. Both then resolve the name to one definition, the
/// same on both, whichever that is: an election under cardinality one,
/// silent (section 10, "Concurrency"). The loser's definition is kept,
/// found by the source map that names it under `todo`.
///
/// Which one wins is computed from the claims' standings once piece 2
/// says how a binding is read: the test then names the winner, not only
/// that the two agree.
#[dialog_common::test]
async fn it_resolves_a_name_bound_on_two_replicas_to_one_definition_on_both() -> Result<()> {
    let replicas = Replicas::open().await?;
    submit(
        &mut fresh()?,
        &replicas.here,
        &replicas.operator,
        &format!(r#"{TODO} (assert (todo todo:1 title: "here"))"#),
    )
    .await?;
    submit(
        &mut fresh()?,
        &replicas.there,
        &replicas.operator,
        &format!(r#"{TODO_OTHER} (assert (todo todo:1 title: "there"))"#),
    )
    .await?;
    replicas.pull(&replicas.there, &replicas.here).await?;
    replicas.pull(&replicas.here, &replicas.there).await?;

    let here = asked(&replicas.here, &replicas.operator).await?;
    let there = asked(&replicas.there, &replicas.operator).await?;
    assert_eq!(here, there, "both resolve `todo` to one definition");
    assert!(
        here == vec![r#"(xyz.todo todo:1 title: "here")"#]
            || here == vec![r#"(xyz.todo.other todo:1 title: "there")"#],
        "to one of the two: {here:?}"
    );
    let definitions = submit(
        &mut fresh()?,
        &replicas.here,
        &replicas.operator,
        "(select (syntax.source/definition of: ?s is: ?d))",
    )
    .await?;
    assert_eq!(
        definitions.len(),
        2,
        "both definitions are kept, each with its source map: {definitions:?}"
    );
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
mod support {
    pub mod filesystem;
}
