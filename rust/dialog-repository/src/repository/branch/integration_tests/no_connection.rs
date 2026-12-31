//! A device whose connection is gone, as the network says it and not as a test
//! env does: nothing listens where the remote is reached.

use super::*;
use crate::Download;
use crate::repository::branch::Route;
use dialog_corpus::Cardinality;
#[cfg(feature = "web-integration-tests")]
use dialog_corpus::{Changes, Update as _};
use dialog_peer::Session;
use futures_util::TryStreamExt as _;

/// How many entities the remote holds: enough for a tree of a few levels.
const ENTITIES: usize = 2_000;

fn says(changes: &mut Changes, of: &str, is: String) -> Result<()> {
    let is = Value::String(is);
    changes.associate("note/text".parse()?, of.parse()?, is, Cardinality::Many);
    Ok(())
}

type Env = Peer<VolatileSpace, Session>;

async fn save(branch: &Branch, env: &Env, changes: Changes) -> Result<()> {
    let commit = branch.transaction().integrate(changes).commit();
    commit.publish().perform(env).await?;
    branch.refresh(env).await?;
    Ok(())
}

async fn held(branch: &Branch, env: &Env, of: &str) -> Result<Vec<Value>> {
    let selector = Selector::new().the("note/text".parse()?).of(of.parse()?);
    let facts = branch.claims().select(selector).to_owned();
    let facts: Vec<Fact> = facts.perform(env).await?.try_collect().await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

/// The remote is reached at `address` and nowhere else, as `branch` knows it
/// until it syncs: a sync asks the host's contacts for the address again.
async fn reach(branch: &Branch, address: &S3SiteAddress, env: &Env) -> Result<()> {
    let mut tracking = branch.tracked();
    let resolved = tracking.resolved.as_mut().context("a remote is tracked")?;
    let routes = resolved.pulls.iter_mut().chain(&mut resolved.pushes);
    let synced = tracking.synced.iter_mut().map(|synced| &mut synced.route);
    for route in routes.chain(synced) {
        if let Route::Remote { addresses, .. } = route {
            *addresses = vec![address.clone().into()];
        }
    }
    branch.tracking().publish(tracking).perform(env).await?;
    Ok(())
}

/// A device that holds a part of the tree creates an entity, writes it again
/// and takes the first text back with no connection. Once there is one it
/// syncs, and the device that wrote the rest has the same.
#[dialog_common::test]
async fn it_saves_with_no_connection_and_syncs_with_one(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (repo, upstream) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "no-connection").await?;
    let mut wrote = Changes::new();
    for at in 0..ENTITIES {
        says(&mut wrote, &format!("id:{at}"), format!("{at:0>200}"))?;
    }
    save(&upstream, &operator, wrote).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let (session, peer) = test_session_with_peer().await;
    let live = s3_site_address(&s3);
    // Nothing listens on port 1 of the loopback, so connecting is refused.
    let dead = S3SiteAddress::builder("http://127.0.0.1:1")
        .region("us-east-1")
        .bucket(&s3.bucket)
        .build()?;
    for site in [&live, &dead] {
        let key = S3Credential::new(&s3.access_key_id, &s3.secret_access_key);
        let secrets = peer.secrets();
        secrets.site(site).save(key).perform(&peer).await?;
    }
    let access = repo.access().claim(&repo);
    let access = access.delegate(peer.did()).perform(&operator).await?;
    peer.access().save(access).perform(&session).await?;
    let replica = peer.space(unique_name("no-connection-replica")).open();
    let replica = replica.perform(&session).await?;
    let origin = connect("origin", live.clone(), repo.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;

    let session = &session;
    let pull = branch.pull(Download::MinimalRanges);
    pull.perform(session).await?.context("a pull")?;
    let mut edit = Changes::new();
    says(&mut edit, "id:7", "mine".to_string())?;
    save(&branch, session, edit).await?;

    reach(&branch, &dead, session).await?;
    let read = held(&branch, session, "id:400").await;
    assert!(read.is_err(), "that part is not here: {read:?}");
    for text in ["first", "second"] {
        let mut made = Changes::new();
        says(&mut made, "aa:new", text.to_string())?;
        save(&branch, session, made).await?;
    }
    let mut taken = Changes::new();
    let first = Value::String("first".to_string());
    taken.dissociate("note/text".parse()?, "aa:new".parse()?, first);
    save(&branch, session, taken).await?;
    assert_eq!(branch.unlooked().noted(session).await?.len(), 2);

    reach(&branch, &live, session).await?;
    branch.push().perform(session).await?.context("a push")?;
    assert_eq!(branch.unlooked().noted(session).await?.len(), 0);
    upstream
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?
        .context("a pull")?;
    for (branch, env) in [(&branch, session), (&upstream, &operator)] {
        let second = Value::String("second".to_string());
        assert_eq!(held(branch, env, "aa:new").await?, [second]);
        assert_eq!(held(branch, env, "id:7").await?.len(), 2);
        let there = Value::String(format!("{:0>200}", 400));
        assert_eq!(held(branch, env, "id:400").await?, [there]);
    }
    Ok(())
}
