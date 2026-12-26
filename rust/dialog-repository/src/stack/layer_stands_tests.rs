//! A transaction through a stack that writes into a durable layer lands
//! at the first try when the layer stands where the transaction read it,
//! whatever was committed through the branch since the stack last wrote
//! the layer (dialog-db/dialog-db#1886), and is refused when the layer
//! moved. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use anyhow::Result;
use dialog_corpus::{Entity, Statement, Value};
use dialog_credentials::Credential;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Cardinality, Term, the};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, CommitError, LayerDeclaration, LayerType, PublishError, Repository, Stack};

type Opened<S> = (Peer<S, Session>, Peer<S>);

fn notes() -> Result<Entity> {
    Ok("memory:notes".parse()?)
}

/// `doc/note` of `doc`, saying its own name.
fn note(doc: &str) -> Result<impl Statement + Clone> {
    Ok(the!("doc/note")
        .of(doc.parse::<Entity>()?)
        .is(doc.to_string()))
}

/// A branch that declares the layer, and a stack on it.
async fn opened<S: PeerSpace>(
    (session, peer): &Opened<S>,
) -> Result<(Repository<Credential>, Branch, Stack)> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes()?, LayerType::Branch))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let stack = branch.stack().perform(session).await?;
    Ok((repo, branch, stack))
}

/// Commit `doc`'s note to the primary, through the branch.
async fn commit<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>, doc: &str) -> Result<()> {
    branch
        .transaction()
        .assert(note(doc)?)
        .commit()
        .publish()
        .perform(env)
        .await?;
    Ok(())
}

/// Write `doc`'s note into the layer, by one transaction of `stack`.
async fn lay<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    doc: &str,
) -> Result<(), CommitError> {
    stack
        .transaction()
        .assert(note(doc).expect("a note").at(notes().expect("a layer")))
        .commit()
        .publish()
        .perform(env)
        .await
        .map(drop)
}

/// The notes a stack opened now reads in the layer, sorted.
async fn laid<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) -> Result<Vec<String>> {
    let stack = branch.stack().perform(env).await?;
    let read = AttributeQuery::new(
        Term::from(the!("doc/note")),
        Term::var("of"),
        Term::var("is"),
        Term::blank(),
        Some(Cardinality::Many),
    )
    .with_layer(Term::Constant(Value::Entity(notes()?)));
    let mut found: Vec<String> = stack
        .query()
        .select(read)
        .perform(env)
        .try_vec()
        .await?
        .into_iter()
        .map(|claim| claim.of.to_string())
        .collect();
    found.sort();
    Ok(found)
}

async fn lands_after_a_commit<S: PeerSpace>(on: Opened<S>) -> Result<()> {
    let (_, branch, stack) = opened(&on).await?;
    let env = &on.0;
    lay(&stack, env, "doc:one").await?;
    for (between, next) in [("doc:a", "doc:two"), ("doc:b", "doc:three")] {
        commit(&branch, env, between).await?;
        lay(&stack, env, next).await?;
    }
    assert_eq!(
        laid(&branch, env).await?,
        ["doc:one", "doc:three", "doc:two"]
    );
    Ok(())
}

/// A layer another stack wrote, on a handle of its own, is one that moved.
async fn refused_when_moved<S: PeerSpace>(on: Opened<S>) -> Result<()> {
    let (repo, branch, stack) = opened(&on).await?;
    let env = &on.0;
    lay(&stack, env, "doc:one").await?;
    let theirs = repo.branch("main").open().perform(env).await?;
    let other = theirs.stack().perform(env).await?;
    lay(&other, env, "doc:theirs").await?;

    branch.refresh(env).await?;
    refuses_and_writes_nothing(&branch, &stack, env).await?;
    assert_eq!(
        laid(&branch, env).await?,
        ["doc:again", "doc:one", "doc:theirs"]
    );
    Ok(())
}

/// A transaction of `stack`, which last read the layer elsewhere than it
/// stands, is refused and leaves the head as it was; the next one lands.
async fn refuses_and_writes_nothing<S: PeerSpace>(
    branch: &Branch,
    stack: &Stack,
    env: &Peer<S, Session>,
) -> Result<()> {
    let head = branch.revision();
    let before = laid(branch, env).await?;
    let refused = lay(stack, env, "doc:refused").await;
    assert!(
        matches!(
            refused,
            Err(CommitError::Publish(PublishError::VersionMismatch { .. }))
        ),
        "{refused:?}"
    );
    branch.refresh(env).await?;
    assert_eq!(branch.revision(), head, "nothing was written");
    assert_eq!(laid(branch, env).await?, before);
    lay(stack, env, "doc:again").await?;
    Ok(())
}

/// Two revisions of the layer minted on one base by one writer have one
/// version and two trees (dialog-db/dialog-db#705). A stack that holds
/// one is refused where the primary points at the other.
async fn refused_at_a_twin<S: PeerSpace>(on: Opened<S>) -> Result<()> {
    let (_, branch, stack) = opened(&on).await?;
    let env = &on.0;
    lay(&stack, env, "doc:one").await?;
    let base = branch.revision().expect("a head");

    lay(&stack, env, "doc:ours").await?;
    let ours = stack.pointed(&notes()?).expect("the layer");
    // As a store restored from an older copy stands: `reset` itself only
    // moves a branch forward.
    branch.reset(base).perform_unchecked(env).await?;
    let other = branch.stack().perform(env).await?;
    lay(&other, env, "doc:twin").await?;
    let twin = other.pointed(&notes()?).expect("the layer");
    assert_eq!(ours.version(), twin.version(), "one version");
    assert_ne!(ours.tree, twin.tree, "two trees");

    refuses_and_writes_nothing(&branch, &stack, env).await?;
    assert_eq!(
        laid(&branch, env).await?,
        ["doc:again", "doc:one", "doc:twin"]
    );
    Ok(())
}

/// [`Stack::transact`], and [`Stack::assert`] with it, reads the layers
/// again before it begins, so it runs once.
async fn transacts_once<S: PeerSpace>(on: Opened<S>) -> Result<()> {
    let (_, branch, stack) = opened(&on).await?;
    let env = &on.0;
    lay(&stack, env, "doc:one").await?;
    commit(&branch, env, "doc:a").await?;
    let runs = Arc::new(AtomicU32::new(0));
    let ran = runs.clone();
    let written = note("doc:two")?.at(notes()?);
    stack
        .transact(move |attempt| {
            ran.store(attempt.number(), Ordering::SeqCst);
            attempt.assert(written.clone());
            async { Ok(()) }
        })
        .perform(env)
        .await?;
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(laid(&branch, env).await?, ["doc:one", "doc:two"]);
    Ok(())
}

#[dialog_common::test]
async fn it_writes_a_layer_after_a_commit_through_the_branch() -> Result<()> {
    lands_after_a_commit(test_session_with_peer().await).await
}

#[dialog_common::test]
async fn it_refuses_a_write_into_a_layer_that_moved() -> Result<()> {
    refused_when_moved(test_session_with_peer().await).await
}

#[dialog_common::test]
async fn it_tells_two_revisions_of_one_version_apart() -> Result<()> {
    refused_at_a_twin(test_session_with_peer().await).await
}

#[dialog_common::test]
async fn it_transacts_once_after_a_commit_through_the_branch() -> Result<()> {
    transacts_once(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_writes_a_layer_after_a_commit_through_the_branch_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    lands_after_a_commit(filesystem_session_with_peer(root.path()).await?).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_write_into_a_layer_that_moved_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    refused_when_moved(filesystem_session_with_peer(root.path()).await?).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_tells_two_revisions_of_one_version_apart_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    refused_at_a_twin(filesystem_session_with_peer(root.path()).await?).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_transacts_once_after_a_commit_through_the_branch_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    transacts_once(filesystem_session_with_peer(root.path()).await?).await
}
