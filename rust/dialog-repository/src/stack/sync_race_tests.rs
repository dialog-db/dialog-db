//! A commit into a layer that lands while a sync merges the layer's two
//! sides is lost (#2016). This test fails: it is the bug, not a fix.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Statement};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Claim, Term};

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
/// peer's at the upstream and not pulled yet.
async fn written_by_two<S: PeerSpace>(env: &Peer<S, Session>, peer: &Peer<S>) -> Result<Stack> {
    let repo = test_repo(env, peer).await;
    let upstream = repo.branch("upstream").open().perform(env).await?;
    let mut ours = None;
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
        ours = Some(stack);
    }
    Ok(ours.expect("two stacks"))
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
        let ours = written_by_two(env, peer).await?;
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
        // A stack opened anew on the same branch, and what the next sync
        // leaves.
        let anew = ours.primary().stack().perform(env).await?;
        let fresh = held(&anew, env).await?;
        ours.sync(Download::MinimalRanges).perform(env).await?;
        let anew = ours.primary().stack().perform(env).await?;
        let after = held(&anew, env).await?;
        if here != all() || fresh != all() || after != all() {
            lost.push((at, here, fresh, after));
        }
    }
    let lost: Vec<String> = lost
        .into_iter()
        .map(|(at, here, fresh, after)| {
            format!("block {at}: here {here:?}, opened anew {fresh:?}, synced again {after:?}")
        })
        .collect();
    assert!(lost.is_empty(), "{lost:#?}");
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_commit_that_lands_during_a_sync() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    it_keeps_it_wherever_it_lands(&session, &peer).await
}
