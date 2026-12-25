//! The futures of what an embedder awaits on a branch with a remote are
//! `Send` on native, as a server's route needs. Each is awaited in one
//! task that any thread may run, so one that is not `Send`, or not for
//! every lifetime it borrows (rust-lang/rust#100013), fails to compile
//! here. The other tests of a provisioned service run on the thread that
//! started them, and ask nothing of their futures.
//!
//! Native only: in the browser nothing is `Send` and nothing needs to be.
//! The same calls run there in the tests of `integration_tests.rs`.

#![cfg(not(target_arch = "wasm32"))]

use super::*;
use dialog_query::attribute::Relation;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeQuery, DeductiveRule, Term, the};
use tokio::spawn;

/// Assert that `of` is named `name`.
fn named(of: &str, name: &str) -> Result<Instruction> {
    let fact = Fact {
        the: "user/name".parse()?,
        of: of.parse()?,
        is: Value::String(name.into()),
    };
    Ok(Instruction::Assert(fact, dialog_corpus::Cardinality::Many))
}

/// `user/called` of whom `user/name` is of.
fn rule() -> Result<DeductiveRule> {
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    let descriptor: DeduceDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": [{
            "attribute": { "the": "user/called" },
            "of": var("this"),
            "is": var("name")
        }],
        "when": [{
            "assert": { "the": { "symbol:": "user/name" }, "cardinality": "one" },
            "where": { "of": var("this"), "is": var("name") }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// Write on one branch and read on another what came through the remote,
/// by each way there is to write, sync and read.
async fn synced(s3: S3Address) -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let (repo, branch) = setup_repo_with_s3_remote(&session, &peer, &s3, "spawned").await?;
    let granted = repo
        .access()
        .claim(&repo)
        .delegate(peer.did())
        .perform(&session)
        .await?;
    peer.access().save(granted).perform(&session).await?;

    let written = branch
        .commit(stream::iter(vec![named("user:1", "Alice")?]))
        .perform(&session)
        .await?;
    let asset = branch
        .asset(stream::iter(vec![Ok(b"the bytes".to_vec())]))
        .import()
        .perform(&session)
        .await?;
    let content = asset.entity()?;
    branch
        .transaction()
        .assert(asset)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    assert!(branch.push().perform(&session).await?.is_some());
    assert_eq!(branch.fetch().perform(&session).await?.len(), 1);

    let other = repo.branch("other").open().perform(&session).await?;
    other.set_upstream(&branch).perform(&session).await?;
    other.reset(written).perform(&session).await?;
    let names = AttributeQuery::from(
        Term::<Relation>::from(the!("user/name"))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    );
    let mut subscription = other.subscribe(names.clone());
    let first = subscription.poll(&session).await?.context("a first poll")?;
    assert_eq!(first.asserted.len(), 1);
    other
        .pull(crate::Download::MinimalRanges)
        .perform(&session)
        .await?;
    other
        .commit(stream::iter(vec![named("user:2", "Bob")?]))
        .merge()
        .perform(&session)
        .await?;
    let second = subscription.poll(&session).await?.context("a change")?;
    assert_eq!(second.asserted.len(), 1);

    let mut reader = Blob::from(content)
        .read((&other).into())
        .perform(&session)
        .await?;
    assert_eq!(
        reader.next().await?.context("bytes")?.as_ref() as &[u8],
        b"the bytes"
    );
    let claims: Vec<_> = other
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&session)
        .await?
        .collect()
        .await;
    assert_eq!(claims.len(), 2);

    let installed = other.transaction().assert(rule()?);
    installed.commit().publish().perform(&session).await?;
    let retracted = other.transaction().retract(rule()?);
    retracted.commit().publish().perform(&session).await?;
    other.refresh(&session).await?;

    let stack = other.stack().perform(&session).await?;
    stack
        .sync(crate::Download::MinimalRanges)
        .perform(&session)
        .await?;
    let rows: Vec<_> = stack
        .query()
        .select(names)
        .perform(&session)
        .collect()
        .await;
    assert_eq!(rows.len(), 2);
    Ok(())
}

#[dialog_common::test]
async fn it_syncs_in_a_task_of_any_thread(s3: S3Address) -> Result<()> {
    spawn(synced(s3)).await?
}
