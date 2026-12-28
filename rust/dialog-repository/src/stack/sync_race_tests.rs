//! A commit into a layer that lands while a sync merges the layer's two
//! sides is kept, and the rows of both sides with it (#2016): the sync
//! merges again at the head the commit left.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[cfg(not(target_arch = "wasm32"))]
use std::path::Path;

use anyhow::Result;
#[cfg(not(target_arch = "wasm32"))]
use dialog_capability::Subject;
use dialog_corpus::{Entity, Statement};
#[cfg(not(target_arch = "wasm32"))]
use dialog_effects::storage::{Directory, Location};
#[cfg(not(target_arch = "wasm32"))]
use dialog_peer::OpenCredential;
use dialog_peer::helpers::test_session_with_peer;
#[cfg(not(target_arch = "wasm32"))]
use dialog_peer::helpers::{onboard, test_grant, test_state, test_system, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Claim, Term};
#[cfg(not(target_arch = "wasm32"))]
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
#[cfg(not(target_arch = "wasm32"))]
use dialog_varsig::Principal as _;

use crate::helpers::{Interposing, Under, test_repo};
use crate::{Download, LayerDeclaration, LayerType, PublishError, PullError, Stack, SyncError};

fn notes() -> Entity {
    "memory:notes".parse().expect("an entity")
}

fn note(text: &str) -> impl Statement + use<> {
    dialog_query::the!("doc/note")
        .of("doc:1".parse::<Entity>().expect("an entity"))
        .is(text.to_string())
        .at(notes())
}

/// The notes the layer holds, sorted.
async fn held<S: PeerSpace>(stack: &Stack, env: &Peer<S, Session>) -> Result<Vec<String>> {
    let the = Term::<Relation>::from(Relation::from(
        "doc/note".parse::<dialog_corpus::Relation>()?,
    ));
    let query = AttributeQuery::from(
        the.of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(dialog_corpus::Value::Entity(notes())));
    let claims: Vec<Claim> = stack.query().select(query).perform(env).try_vec().await?;
    let mut rows: Vec<String> = claims
        .iter()
        .map(|claim| format!("{:?}", claim.is))
        .collect();
    rows.sort();
    Ok(rows)
}

/// What the layer holds of the notes every replica wrote.
fn all() -> [&'static str; 3] {
    [
        "String(\"between\")",
        "String(\"ours\")",
        "String(\"theirs\")",
    ]
}

/// A stack whose replica and a peer each wrote a note into the layer, the
/// peer's at the upstream and not pulled yet; and the peer's stack.
async fn written_by_two<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(Stack, Stack)> {
    let repo = test_repo(env, peer).await;
    let upstream = repo.branch("upstream").open().perform(env).await?;
    let mut stacks = Vec::new();
    for name in ["theirs", "ours"] {
        let branch = repo.branch(name).open().perform(env).await?;
        branch.set_upstream(&upstream).perform(env).await?;
        branch
            .transaction()
            .assert(LayerDeclaration::new(notes(), LayerType::Branch))
            .commit()
            .publish()
            .perform(env)
            .await?;
        branch.refresh(env).await?;
        let stack = branch.stack().perform(env).await?;
        stack.assert(note(name)).perform(env).await?;
        if name == "theirs" {
            branch.push().perform(env).await?;
        }
        stacks.push(stack);
    }
    let ours = stacks.pop().expect("two stacks");
    Ok((ours, stacks.pop().expect("two stacks")))
}

/// A commit into the layer, landing under each block the sync reads in turn.
async fn it_keeps_it_wherever_it_lands<S: PeerSpace>(
    env: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()>
where
    Peer<S, Session>: Clone,
{
    let mut lost = Vec::new();
    for at in 1.. {
        let (ours, theirs) = written_by_two(env, peer).await?;
        let interposing = Interposing::new(env.clone());
        let stack = ours.clone();
        interposing.under(Under::NodeRead, at, move |env| {
            Box::pin(async move {
                stack
                    .assert(note("between"))
                    .perform(env)
                    .await
                    .expect("the commit lands");
            })
        });
        let synced = ours
            .sync(Download::MinimalRanges)
            .perform(&interposing)
            .await;
        match synced {
            Ok(()) => {}
            // It landed while the pull merged the heads, which says so and
            // moves nothing: the next sync takes both.
            Err(SyncError::Pull(PullError::Publish(PublishError::VersionMismatch { .. }))) => {
                ours.sync(Download::MinimalRanges).perform(env).await?;
            }
            Err(error) => return Err(error.into()),
        }
        if !interposing.fired() {
            assert!(at > 1, "a sync reads a block");
            break;
        }
        let here = held(&ours, env).await?;
        // Read by a stack opened anew too, which reads where the primary
        // points the layer, and by the peer once it syncs.
        let anew = ours.primary().stack().perform(env).await?;
        let anew = held(&anew, env).await?;
        ours.sync(Download::MinimalRanges).perform(env).await?;
        theirs.sync(Download::MinimalRanges).perform(env).await?;
        let theirs = theirs.primary().stack().perform(env).await?;
        let there = held(&theirs, env).await?;
        if here != all() || anew != all() || there != all() {
            lost.push(format!(
                "block {at}: here {here:?}, opened anew {anew:?}, at the peer {there:?}"
            ));
        }
    }
    assert!(lost.is_empty(), "{lost:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_commit_that_lands_during_a_sync() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    it_keeps_it_wherever_it_lands(&session, &peer).await
}

/// A session on a fresh peer kept on the filesystem under `root`, and the
/// peer it is a session of.
#[cfg(not(target_arch = "wasm32"))]
async fn filesystem_session_with_peer(
    root: &Path,
) -> Result<(Peer<NativeSpace, Session>, Peer<NativeSpace>)> {
    let base = Directory::At(root.to_string_lossy().into_owned());
    let name = unique_name("peer");
    let storage = Storage::<NativeSpace>::default().owned_by(test_system().await.did());
    let credential = OpenCredential::open(name.clone())
        .at(base.clone())
        .perform(&CredentialStore::<NativeSpace>::default())
        .await?;
    let peer = Peer::new(credential.clone())
        .at(Location::new(base.clone(), name))
        .with(storage)
        .space(test_state(&credential.did()))
        .grant(test_grant().await)
        .base(base)
        .await?;
    onboard(&peer).await?;
    let session = peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await?;
    Ok((session, peer))
}

/// On the filesystem provider; the volatile case covers the web.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_commit_that_lands_during_a_sync_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    it_keeps_it_wherever_it_lands(&session, &peer).await
}

// Random runs of three replicas over one durable layer, and the races they grew from.
mod random;
