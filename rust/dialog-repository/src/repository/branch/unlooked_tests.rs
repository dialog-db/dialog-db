//! A device that holds a part of the tree saves with the remote away, and
//! notes each key it wrote without having looked at what stood there.

use anyhow::{Context as _, Result};
use dialog_common::helpers::entropy;
use dialog_corpus::{Cardinality, Changes, Fact, Selector, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, Session};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use futures_util::TryStreamExt as _;

use crate::helpers::{Failing, Refusal, connect};
use crate::{Branch, CommitError, Download, RepositoryExt as _, SiteAddress};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

type Env = Failing<Peer<VolatileSpace, Session>>;

/// How many entities upstream holds, each with a text of a length that takes
/// the tree to a few levels.
const ENTITIES: usize = 2_000;

fn text(at: usize) -> Value {
    Value::String(format!("{at:0>200}"))
}

/// A branch of a replica that adopted a head and has read none of its tree, and
/// the env it is used through. It does not hold the root either, so it takes a
/// read or a save with the remote there before it can save without.
async fn part() -> Result<(Branch, Env)> {
    let (_, replica) = devices().await?;
    Ok(replica)
}

/// The device that wrote what upstream holds and so has all of it, and one that
/// is as [`part`] says.
async fn devices() -> Result<((Branch, Env), (Branch, Env))> {
    let (session, peer) = test_session_with_peer().await;
    let seed = Seed::new(2322);
    let _entropy: entropy::Seeded = seed.entropy();
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("unlooked"))
        .create()
        .with_credential(seed.signer("space").await?)
        .perform(&operator)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("unlooked"));
    let site = FileSystem::open(&location).await?;
    repository
        .did()
        .credential()
        .key("self")
        .save(dialog_credentials::Credential::Signer(
            repository.credential().clone(),
        ))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
    let upstream = repository.branch("main").open().perform(&operator).await?;
    let served = remote.branch("main").open().perform(&operator).await?;
    upstream.set_upstream(served).perform(&operator).await?;
    let mut held = Changes::new();
    for at in 0..ENTITIES {
        held.associate(
            "note/text".parse()?,
            format!("id:{at}").parse()?,
            text(at),
            Cardinality::Many,
        );
    }
    let commit = upstream.transaction().integrate(held).commit();
    commit.publish().perform(&operator).await?;
    upstream.push().perform(&operator).await?.context("push")?;

    let access = repository.access().claim(&repository);
    let access = access.delegate(peer.did()).perform(&operator).await?;
    peer.access().save(access).perform(&session).await?;
    let replica = peer.space(unique_name("replica"));
    let replica = replica.open().perform(&session).await?;
    let origin = connect("origin", address, repository.did(), &session).await?;
    let branch = replica.branch("main").open().perform(&session).await?;
    let tracked = origin.branch("main").open().perform(&session).await?;
    branch.set_upstream(tracked).perform(&session).await?;
    let env = Failing::new(session);
    let pull = branch.pull(Download::MinimalRanges);
    pull.perform(&env).await?.context("the head is adopted")?;
    Ok(((upstream, Failing::new(operator)), (branch, env)))
}

fn says(of: &str, is: Value, cardinality: Cardinality) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate("note/text".parse()?, of.parse()?, is, cardinality);
    Ok(changes)
}

async fn save(branch: &Branch, env: &Env, changes: Changes) -> Result<(), CommitError> {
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

/// An entity is created and written again with the remote away. Each key
/// written without a look is noted, and one the device wrote itself, which it
/// sees, is not. With the remote there a save looks, and notes nothing.
#[dialog_common::test]
async fn it_saves_with_the_remote_away_and_notes_what_it_did_not_see() -> Result<()> {
    for cardinality in [Cardinality::Many, Cardinality::One] {
        let (branch, env) = part().await?;
        save(&branch, &env, says("id:7", text(1), cardinality)?).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 0, "it looked");

        env.offline(true);
        let first = Value::String("first".to_string());
        save(&branch, &env, says("aa:new", first.clone(), cardinality)?).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 1);
        save(&branch, &env, says("aa:new", first.clone(), cardinality)?).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 1, "it saw it");

        env.offline(false);
        assert_eq!(held(&branch, &env, "aa:new").await?, [first]);
        assert_eq!(held(&branch, &env, "id:8").await?, [text(8)]);
    }
    Ok(())
}

/// The note is written before the head moves: a save stopped at the first
/// cell it writes leaves the head where it was, and one whose head was never
/// written has its note.
#[dialog_common::test]
async fn it_notes_a_key_before_the_head_moves() -> Result<()> {
    let mut landed = false;
    for at in 1..8 {
        let (branch, env) = part().await?;
        save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
        env.offline(true);
        env.refuse(Refusal::Cell, at);
        let first = Value::String("first".to_string());
        let before = branch.revision();
        let saved = save(&branch, &env, says("aa:new", first, Cardinality::Many)?).await;
        env.heal();
        branch.refresh(&env).await?;
        let noted = branch.unlooked().noted(&env).await?.len();
        if branch.revision() != before {
            landed = true;
            assert_eq!(noted, 1, "the head moved at {at} with no note: {saved:?}");
        }
    }
    assert!(landed, "no save got as far as its head");
    Ok(())
}

async fn take_out(branch: &Branch, env: &Env, of: &str, is: Value) -> Result<()> {
    let mut changes = Changes::new();
    changes.dissociate("note/text".parse()?, of.parse()?, is);
    save(branch, env, changes).await?;
    Ok(())
}

/// Both devices sync until neither has anything for the other.
async fn sync(devices: [(&Branch, &Env); 2]) -> Result<()> {
    for _ in 0..2 {
        for (branch, env) in devices {
            branch.refresh(env).await?;
            branch.pull(Download::MinimalRanges).perform(env).await?;
            branch.push().perform(env).await?;
            branch.refresh(env).await?;
        }
    }
    Ok(())
}

/// What a device writes without having looked, and then does to it, comes to the
/// same on both devices, and to what the person did last: a value that was
/// there already and is written again stays, one that is written again and
/// taken out is gone, whoever wrote it first.
///
/// Without the settling the last is wrong: the retraction covers the one
/// version its writer saw, and the value the other device wrote comes back.
#[dialog_common::test]
async fn it_comes_to_the_same_on_both_devices() -> Result<()> {
    for cardinality in [Cardinality::Many, Cardinality::One] {
        let ((other, there), (branch, env)) = devices().await?;
        save(&branch, &env, says("id:7", text(1), cardinality)?).await?;

        env.offline(true);
        for at in [1200, 1300, 1400] {
            let of = format!("id:{at}");
            save(&branch, &env, says(&of, text(at), cardinality)?).await?;
        }
        take_out(&branch, &env, "id:1300", text(1300)).await?;
        for value in ["first", "second", "third"] {
            let value = Value::String(value.to_string());
            save(&branch, &env, says("aa:new", value, Cardinality::One)?).await?;
        }
        let mine = Value::String("mine".to_string());
        save(&branch, &env, says("aa:gone", mine.clone(), cardinality)?).await?;
        take_out(&branch, &env, "aa:gone", mine).await?;
        assert_ne!(branch.unlooked().noted(&env).await?.len(), 0);
        env.offline(false);

        sync([(&branch, &env), (&other, &there)]).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 0, "all settled");
        take_out(&other, &there, "id:1400", text(1400)).await?;
        sync([(&other, &there), (&branch, &env)]).await?;

        for (device, env) in [(&branch, &env), (&other, &there)] {
            let third = Value::String("third".to_string());
            assert_eq!(held(device, env, "id:1200").await?, [text(1200)]);
            assert_eq!(held(device, env, "id:1300").await?, [], "taken out here");
            assert_eq!(held(device, env, "id:1400").await?, [], "taken out there");
            assert_eq!(held(device, env, "aa:new").await?, [third]);
            assert_eq!(held(device, env, "aa:gone").await?, []);
        }
        let tree = |branch: &Branch| branch.revision().map(|head| head.tree);
        assert_eq!(tree(&branch), tree(&other));
    }
    Ok(())
}
