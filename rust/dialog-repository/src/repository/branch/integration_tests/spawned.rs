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
use crate::helpers::test_repo;
use crate::registry;
use crate::repository::{secrets, spaces};
use crate::{
    Imported, MigrateAccess as _, RepositoryMemoryExt as _, WatchRemoteBranchError, channel_layer,
};
use anyhow::bail;
use async_trait::async_trait;
use dialog_corpus::{DialogCorpusError, Exporter};
use dialog_credentials::key::ExtractableKey as _;
use dialog_credentials::{Ed25519Signer, Extractable};
use dialog_effects::Rejection;
use dialog_effects::authority::Identify;
use dialog_effects::memory::MemoryError;
use dialog_query::attribute::Relation;
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{AttributeQuery, DeductiveRule, Term, the};
use futures_util::pin_mut;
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

    let mut reader = Blob::from(content.clone())
        .read((&other).into())
        .perform(&session)
        .await?;
    assert_eq!(
        reader.next().await?.context("bytes")?.as_ref() as &[u8],
        b"the bytes"
    );
    let archive = &other;
    assert_eq!(
        Blob::from(content.clone())
            .size(archive.into())
            .perform(&session)
            .await?,
        Some(9)
    );
    let direct = Blob::import(stream::iter(vec![Ok(b"written".to_vec())]))
        .write(archive.into())
        .perform(&session)
        .await?;
    Blob::from(direct)
        .retract(archive.into())
        .perform(&session)
        .await?;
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
    other
        .download(crate::Download::MinimalRanges)
        .perform(&session)
        .await?;

    // S3 cannot follow a cell, so the watch is refused. The stream it would
    // answer is read all the same, or it could stop being `Send` unseen.
    let origin = connect("watched", s3_site_address(&s3), repo.did(), &session).await?;
    let remote = origin.branch("main").open().perform(&session).await?;
    match remote.watch().perform(&session).await {
        Ok(heads) => {
            pin_mut!(heads);
            heads.next().await;
            bail!("S3 began a watch");
        }
        Err(error) => assert!(
            matches!(
                &error,
                WatchRemoteBranchError::Watch(MemoryError::Rejected(Rejection::Unsupported { .. }))
            ),
            "{error:?}"
        ),
    }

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

/// Counts the facts an export writes.
struct Count(usize);

#[async_trait]
impl Exporter for &mut Count {
    async fn write(&mut self, _: &Fact) -> Result<(), DialogCorpusError> {
        self.0 += 1;
        Ok(())
    }

    async fn close(&mut self) -> Result<(), DialogCorpusError> {
        Ok(())
    }
}

/// Make a repository and find it again, by each way there is, and copy
/// what it holds.
async fn kept() -> Result<()> {
    let storage = test_storage().await;
    let peer = open_peer(storage.clone(), Location::profile(unique_name("kept"))).await?;
    // Nothing is held in the store this moves delegations out of.
    let moved = peer.access().migrate().perform(&storage).await?;
    assert!(moved.is_empty());
    let session = peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await?;

    let name = unique_name("spawned");
    let key = <Ed25519Signer<Extractable>>::generate().await?;
    let created = peer
        .space(name.clone())
        .create()
        .with_credential(key)
        .perform(&session)
        .await?;
    let loaded = peer.space(name.clone()).load().perform(&session).await?;
    assert_eq!(loaded.did(), created.did());
    let repo = peer.space(name.clone()).open().perform(&session).await?;
    assert_eq!(repo.did(), created.did());
    repo.upgrade().perform(&session).await?;

    let registry = Subject::from(repo.did())
        .registry()
        .open()
        .perform(&session)
        .await?;
    let identity = Identify.perform(&session).await?;
    registry::record(&registry, &identity, "main", &session).await?;
    let branches = registry::list(&registry, &identity, &session).await?;
    assert!(branches.iter().any(|branch| branch.name.0 == "main"));

    let branch = repo.branch("main").open().perform(&session).await?;
    // No peer keeps its state here, so there is nothing to find.
    let found = spaces::find(&branch, &peer.did(), &name, &session).await?;
    assert!(found.is_empty());
    let secrets = secrets::secrets_of(&branch, &peer.did(), &session).await?;
    assert!(secrets.is_empty());

    let fact = Fact {
        the: "user/name".parse()?,
        of: "user:1".parse()?,
        is: Value::String("Alice".into()),
    };
    branch
        .import(stream::iter(vec![Ok::<_, DialogCorpusError>(fact)]))
        .perform(&session)
        .await?;
    let mut count = Count(0);
    branch.export(&mut count).perform(&session).await?;
    assert!(count.0 > 0);

    let snapshot = branch.snapshot().context("the branch has a head")?;
    let items: Vec<_> = snapshot.export().perform(&session).collect().await;
    let other = peer
        .space(unique_name("copy"))
        .create()
        .perform(&session)
        .await?;
    let copied: Imported = other.import(stream::iter(items)).perform(&session).await?;
    assert!(copied.blocks > 0);
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_repository_in_a_task_of_any_thread() -> Result<()> {
    spawn(kept()).await?
}

/// Write through a stack by each way there is, and read what arrives.
async fn stacked() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let stack = branch.stack().perform(&session).await?;
    let called = |of: &str| -> Result<_> {
        Ok(the!("user/name")
            .of(of.parse::<Entity>()?)
            .is(of.to_string()))
    };
    let names = AttributeQuery::from(
        Term::<Relation>::from(the!("user/name"))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    );
    let mut reader = stack.subscribe(names.clone());
    stack.settle(&session).await?;

    stack
        .transaction()
        .assert(called("user:1")?)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    let batch = stack
        .transaction()
        .assert(called("user:2")?)
        .commit()
        .perform(&session)
        .await?;
    let batch = batch
        .assert(called("user:3")?)
        .commit()
        .perform(&session)
        .await?;
    batch.publish().perform(&session).await?;
    let batch = stack
        .transaction()
        .assert(called("user:4")?)
        .commit()
        .perform(&session)
        .await?;
    batch
        .assert(called("user:5")?)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    stack.settle(&session).await?;
    let delivered: usize = reader
        .next()
        .await
        .iter()
        .map(|delta| delta.asserted.len())
        .sum();
    assert_eq!(delivered, 5);

    let channel = channel_layer();
    let mut rows = stack.arrivals_rows(&channel).context("a channel")?;
    let mut polled = stack
        .arrivals(&channel, names.clone())
        .context("a channel")?;
    let mut awaited = stack.arrivals(&channel, names).context("a channel")?;
    let report = stack.invoke(called("user:6")?).perform(&session).await?;
    report.effect().perform(&session).await?;
    assert!(!rows.next_rows().await.is_empty());
    assert_eq!(polled.poll(&session).await?.len(), 1);
    assert_eq!(awaited.next(&session).await?.len(), 1);
    Ok(())
}

#[dialog_common::test]
async fn it_writes_through_a_stack_in_a_task_of_any_thread() -> Result<()> {
    spawn(stacked()).await?
}
