//! A device that holds a part of the tree saves with the remote away, and
//! notes each key it wrote without having looked at what stood there.

use anyhow::{Context as _, Result, bail, ensure};
use dialog_capability::identity::Fields;
use dialog_common::helpers::entropy;
use dialog_corpus::tree::CorpusNode;
use dialog_corpus::{Cardinality, Changes, DialogCorpusError, Fact, Selector, Update as _, Value};
use dialog_effects::authority::Attest;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{Seed, test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{ConceptQuery, Output as _, Parameters, Term};
use dialog_remote_fs::FsAddress;
use dialog_search_tree::nodes;
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::VolatileSpace;
use dialog_storage::resource::Resource as _;
use futures_util::TryStreamExt as _;
use futures_util::future::join;
use std::collections::BTreeSet;
use std::slice;

#[cfg(not(target_arch = "wasm32"))]
use super::unlooked::Unlooked;
use super::unlooked::settling::{Settling, settle};
use crate::helpers::{Counting, Failing, Fault, Refusal, connect, yield_once};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::{filesystem_session_with_peer, test_repo};
use crate::repository::memory::RepositoryMemoryExt as _;
use crate::{
    Branch, CommitError, ConnectedBranch, Download, PublishError, PullError, PushError,
    RepositoryExt as _, Revision, SiteAddress, SyncError, Upstream,
};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

mod schedules;

type Env<S = VolatileSpace> = Failing<Counting<Peer<S, Session>>>;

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
    devices_of(ENTITIES).await
}

async fn devices_of(entities: usize) -> Result<((Branch, Env), (Branch, Env))> {
    beside(texts(entities)?, test_session_with_peer().await).await
}

/// `entities` entities, each with its text.
fn texts(entities: usize) -> Result<Changes> {
    let mut texts = Changes::new();
    for at in 0..entities {
        let of = format!("id:{at}").parse()?;
        texts.associate("note/text".parse()?, of, text(at), Cardinality::Many);
    }
    Ok(texts)
}

/// [`devices`] of a space that holds `held`, the second of which is `peer` with
/// its `session`.
async fn beside<S: PeerSpace>(
    held: Changes,
    (session, peer): (Peer<S, Session>, Peer<S>),
) -> Result<((Branch, Env), (Branch, Env<S>))> {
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
    let env = Failing::new(Counting::new(session));
    let pull = branch.pull(Download::MinimalRanges);
    pull.perform(&env).await?.context("the head is adopted")?;
    Ok((
        (upstream, Failing::new(Counting::new(operator))),
        (branch, env),
    ))
}

fn says(of: &str, is: Value, cardinality: Cardinality) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate("note/text".parse()?, of.parse()?, is, cardinality);
    Ok(changes)
}

async fn save<S: PeerSpace>(
    branch: &Branch,
    env: &Env<S>,
    changes: Changes,
) -> Result<(), CommitError> {
    let commit = branch.transaction().integrate(changes).commit();
    commit.publish().perform(env).await?;
    branch.refresh(env).await?;
    Ok(())
}

async fn held<S: PeerSpace>(branch: &Branch, env: &Env<S>, of: &str) -> Result<Vec<Value>> {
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

/// The branch at the remote that `branch` syncs with.
async fn remote_of<S: PeerSpace>(branch: &Branch, env: &Env<S>) -> Result<ConnectedBranch> {
    let upstream = branch.pulls().iter().next().cloned();
    let Some(Upstream::Remote { remote, branch, .. }) = upstream else {
        bail!("no remote is tracked");
    };
    Ok(remote.branch(branch).open().perform(env).await?)
}

async fn pull<S: PeerSpace>(
    into: &Branch,
    from: &Branch,
    env: &Env<S>,
) -> Result<Option<Revision>, PullError> {
    let pull = into.pull(Download::MinimalRanges).from(from);
    pull.perform(env).await
}

async fn take_out<S: PeerSpace>(branch: &Branch, env: &Env<S>, of: &str, is: Value) -> Result<()> {
    let mut changes = Changes::new();
    changes.dissociate("note/text".parse()?, of.parse()?, is);
    save(branch, env, changes).await?;
    Ok(())
}

/// The branch takes what the remote has, and gives it what it has.
async fn exchange<S: PeerSpace>(branch: &Branch, env: &Env<S>) -> Result<()> {
    branch.refresh(env).await?;
    branch.pull(Download::MinimalRanges).perform(env).await?;
    branch.push().perform(env).await?;
    branch.refresh(env).await?;
    Ok(())
}

/// Both devices sync until neither has anything for the other.
async fn sync(devices: [(&Branch, &Env); 2]) -> Result<()> {
    for _ in 0..2 {
        for (branch, env) in devices {
            exchange(branch, env).await?;
        }
    }
    Ok(())
}

/// What a device writes without having looked, and then does to it, comes to the
/// same on both devices, and to what the person did last: a value that was
/// there already and is written again stays, one that is written again and
/// taken out is gone, whoever wrote it first.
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
        // The other device writes meanwhile, so that it has to merge what comes,
        // and does not take the tree as it is.
        save(&other, &there, says("id:20", text(1), cardinality)?).await?;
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

/// A save that stops before its head moves has written its note, and leaves its
/// version to the next commit. The note says nothing of that commit: what the
/// stopped save would have written again stays, on both devices.
#[dialog_common::test]
async fn it_takes_no_version_used_again_for_the_write_that_stopped() -> Result<()> {
    let mut stopped = false;
    for at in 1..8 {
        let ((other, there), (branch, env)) = devices().await?;
        save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
        env.offline(true);
        let before = branch.revision();
        env.refuse(Refusal::Cell, at);
        let again = says("id:1200", text(1200), Cardinality::Many)?;
        let saved = save(&branch, &env, again).await;
        env.heal();
        branch.refresh(&env).await?;
        if branch.revision() != before || branch.unlooked().noted(&env).await?.is_empty() {
            continue;
        }
        stopped = true;
        assert!(matches!(saved, Err(CommitError::Publish(_))), "{saved:?}");

        // What is seen here, so that this commit has no note of its own.
        save(&branch, &env, says("id:7", text(2), Cardinality::Many)?).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 1);
        save(&other, &there, says("id:20", text(1), Cardinality::Many)?).await?;
        env.offline(false);
        sync([(&branch, &env), (&other, &there)]).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 0);
        for (device, env) in [(&branch, &env), (&other, &there)] {
            assert_eq!(held(device, env, "id:1200").await?, [text(1200)]);
        }
    }
    assert!(stopped, "no save stopped between its note and its head");
    Ok(())
}

/// A branch started from a revision older than the settling finds the note open
/// again, though another branch of the device settled it, and so does one that
/// was reset to that revision under a handle that had looked before.
#[dialog_common::test]
async fn it_settles_again_for_a_branch_of_an_older_revision() -> Result<()> {
    let ((other, there), (branch, env)) = devices().await?;
    save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
    let later = branch
        .subject()
        .branch("later")
        .open()
        .perform(&env)
        .await?;
    later
        .pull(Download::MinimalRanges)
        .from(&branch)
        .perform(&env)
        .await?;

    env.offline(true);
    let again = says("id:1200", text(1200), Cardinality::Many)?;
    save(&branch, &env, again).await?;
    let older = branch.revision().context("a head")?;
    env.offline(false);
    save(&other, &there, says("id:20", text(1), Cardinality::Many)?).await?;
    sync([(&branch, &env), (&other, &there)]).await?;
    assert_eq!(branch.unlooked().noted(&env).await?.len(), 0);
    // It looks through the settled notes, and none is open for its head.
    let settled = settle(&later, Settling::Refuses, &env).await?;
    assert_eq!(settled.revision, later.revision());

    later.reset(older).perform(&env).await?;
    take_out(&later, &env, "id:1200", text(1200)).await?;
    branch
        .pull(Download::MinimalRanges)
        .from(&later)
        .perform(&env)
        .await?;
    sync([(&branch, &env), (&other, &there)]).await?;
    for (device, env) in [(&branch, &env), (&other, &there)] {
        assert_eq!(held(device, env, "id:1200").await?, []);
    }
    Ok(())
}

/// Writes more than any other device of a test does, so that a merge into
/// `branch` starts from its tree.
async fn write_much(branch: &Branch, env: &Env) -> Result<()> {
    for at in 0..8 {
        let of = format!("side:{at}");
        save(branch, env, says(&of, text(at), Cardinality::Many)?).await?;
    }
    Ok(())
}

/// A value written again without a look and then taken out is gone from every
/// device, also where a branch that still holds the older one takes from the
/// remote for the first time, and has written more than came: what the remote
/// changed is then taken into its own tree, and what only that holds stays
/// unless a record covers it. Without the settling the retraction covers only
/// what its writer saw, and the value stands there for good.
#[dialog_common::test]
async fn it_takes_out_what_it_did_not_see_where_a_merge_has_no_base() -> Result<()> {
    for cardinality in [Cardinality::Many, Cardinality::One] {
        let ((other, there), (branch, env)) = devices().await?;
        save(&branch, &env, says("id:7", text(1), cardinality)?).await?;
        let side = other
            .subject()
            .branch("side")
            .open()
            .perform(&there)
            .await?;
        side.pull(Download::MinimalRanges)
            .from(&other)
            .perform(&there)
            .await?;
        write_much(&side, &there).await?;

        env.offline(true);
        save(&branch, &env, says("id:1300", text(1300), cardinality)?).await?;
        take_out(&branch, &env, "id:1300", text(1300)).await?;
        env.offline(false);
        branch.push().perform(&env).await?;

        let remote = remote_of(&other, &there).await?;
        side.pull(Download::MinimalRanges)
            .from(remote)
            .perform(&there)
            .await?;
        assert_eq!(held(&side, &there, "id:1300").await?, []);
        assert_eq!(held(&side, &there, "side:0").await?, [text(0)]);
    }
    Ok(())
}

/// The text and the entity spelled `id:5`: two values, though their bytes are
/// the same and so are their hashes.
fn spelled_alike() -> Result<[Value; 2]> {
    let spelled = "id:5".to_string();
    let entity = spelled.parse()?;
    Ok([Value::String(spelled), Value::Entity(entity)])
}

/// Two values spelled the same are written in one commit, so a record that
/// covers its version tells them apart by the type alone. Taking the one out
/// with the remote away takes out what stood there of it, and leaves the other,
/// on a branch that merges from no base and on one that stitches the trees of
/// two long lines, for which the records of what is covered alone are read.
#[dialog_common::test]
async fn it_leaves_the_value_of_another_type_that_is_spelled_the_same() -> Result<()> {
    let [string, entity] = spelled_alike()?;
    for (out, stays) in [(&string, &entity), (&entity, &string)] {
        let mut held_first = texts(ENTITIES)?;
        for value in [out, stays] {
            let (the, of) = ("note/text".parse()?, "id:1300".parse()?);
            held_first.associate(the, of, value.clone(), Cardinality::Many);
        }
        let devices = beside(held_first, test_session_with_peer().await).await?;
        let ((other, there), (branch, env)) = devices;
        let side = other.subject().branch("side").open();
        let side = side.perform(&there).await?;
        pull(&side, &other, &there).await?;
        for (branch, env) in [(&side, &there), (&other, &there), (&branch, &env)] {
            save(branch, env, says("id:7", text(1), Cardinality::Many)?).await?;
            write_much(branch, env).await?;
        }

        env.offline(true);
        let again = says("id:1300", out.clone(), Cardinality::Many)?;
        save(&branch, &env, again).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 1);
        take_out(&branch, &env, "id:1300", out.clone()).await?;
        env.offline(false);
        branch.push().perform(&env).await?;

        let remote = remote_of(&other, &there).await?;
        for (name, branch) in [("no base", &side), ("long lines", &other)] {
            let from = branch.pull(Download::MinimalRanges).from(remote.clone());
            from.perform(&there).await?;
            let left = held(branch, &there, "id:1300").await?;
            assert!(!left.contains(out), "{name}: {out:?} was taken out");
            assert!(left.contains(stays), "{name}: {stays:?} was not");
        }
    }
    Ok(())
}

/// `branch` pushes, and its head reaches the remote as an earlier release
/// would have minted it.
async fn push_as_an_earlier_release(branch: &Branch, env: &Env) -> Result<()> {
    branch.push().perform(env).await?;
    let mut head = branch.revision().context("a head")?;
    head.format = Fields::at_level(0);
    head.signature = Attest::new(head.payload()).perform(env).await?;
    let remote = remote_of(branch, env).await?;
    remote.fetch().perform(env).await?;
    // As that release did: this one publishes no head that waits.
    let there = remote.repository().connection(env);
    remote.upstream().publish(head).perform(&there).await?;
    Ok(())
}

/// A device that has moved saves with the remote away, and pulls what a device
/// on an earlier release wrote, which makes a migration due again. The call that
/// pushes the migration settles the save first: what it hid is gone from a
/// branch that still held it.
#[dialog_common::test]
async fn it_settles_before_a_migration_is_pushed() -> Result<()> {
    let ((other, there), (branch, env)) = devices().await?;
    let side = other.subject().branch("side").open();
    let side = side.perform(&there).await?;
    pull(&side, &other, &there).await?;
    write_much(&side, &there).await?;
    save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
    save(&other, &there, says("id:9", text(1), Cardinality::Many)?).await?;
    push_as_an_earlier_release(&other, &there).await?;

    env.offline(true);
    save(
        &branch,
        &env,
        says("id:1300", text(1300), Cardinality::Many)?,
    )
    .await?;
    take_out(&branch, &env, "id:1300", text(1300)).await?;
    assert_eq!(branch.unlooked().noted(&env).await?.len(), 1);
    env.offline(false);
    let synced = branch.migrate().sync(Download::MinimalRanges);
    let migrated = synced.perform(&env).await?;
    assert!(migrated.revision.is_some(), "a migration was due");
    branch.refresh(&env).await?;
    assert_eq!(branch.unlooked().noted(&env).await?.len(), 0);
    let remote = remote_of(&other, &there).await?;
    let sent = remote.fetch().perform(&there).await?;
    assert_eq!(sent, branch.revision());

    let from = side.pull(Download::MinimalRanges).from(remote);
    from.perform(&there).await?;
    assert_eq!(held(&side, &there, "id:1300").await?, []);
    assert_eq!(held(&side, &there, "side:0").await?, [text(0)]);
    assert_eq!(held(&branch, &env, "id:1300").await?, []);
    Ok(())
}

/// A migration begun over a save that no sync has looked at is not pushed, with
/// the remote there or not: nothing is sent, the branch is as it was, and the
/// note stays for the next sync, which settles it.
#[dialog_common::test]
async fn it_pushes_no_migration_over_a_note_open() -> Result<()> {
    let (branch, env) = part().await?;
    save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
    env.offline(true);
    save(
        &branch,
        &env,
        says("id:1300", text(1300), Cardinality::Many)?,
    )
    .await?;
    env.offline(false);
    let head = branch.revision();
    let remote = remote_of(&branch, &env).await?;
    let there = remote.fetch().perform(&env).await?;

    let begun = branch.migration().to_push().perform(&env).await?;
    let batch = begun.context("a head")?.batch;
    let more = says("aa:own", text(2), Cardinality::Many)?;
    let batch = batch.transaction().integrate(more).commit();
    let batch = batch.perform(&env).await?;
    let refused = batch.migrate().push(&branch).perform(&env).await;
    assert!(
        matches!(
            refused,
            Err(SyncError::Pull(PullError::Publish(
                PublishError::VersionMismatch { .. }
            )))
        ),
        "{refused:?}"
    );
    branch.refresh(&env).await?;
    assert_eq!(branch.revision(), head);
    assert_eq!(remote.fetch().perform(&env).await?, there);
    assert_eq!(branch.unlooked().noted(&env).await?.len(), 1);

    let synced = branch.migrate().sync(Download::MinimalRanges);
    synced.perform(&env).await?;
    branch.refresh(&env).await?;
    assert_eq!(branch.unlooked().noted(&env).await?.len(), 0);
    assert_eq!(remote.fetch().perform(&env).await?, branch.revision());
    assert_eq!(held(&branch, &env, "id:1300").await?, [text(1300)]);
    Ok(())
}

/// Nothing of a migration that is to be pushed is written without a look, as
/// it leaves the device before a sync can settle it: with the remote away the
/// commit is refused for that, and no note is made.
#[dialog_common::test]
async fn it_looks_at_all_it_writes_in_a_migration_to_push() -> Result<()> {
    let (branch, env) = part().await?;
    save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
    let more = || says("id:1300", text(1300), Cardinality::Many);
    for away in [true, false] {
        let begun = branch.migration().to_push().perform(&env).await?;
        let batch = begun.context("a head")?.batch;
        env.offline(away);
        let commit = batch.transaction().integrate(more()?).commit();
        let staged = commit.perform(&env).await.map(drop);
        env.offline(false);
        match &staged {
            Err(CommitError::Fact(DialogCorpusError::Rejected(why))) if away => {
                assert!(why.is_transient(), "{why:?}");
            }
            staged => assert!(!away && staged.is_ok(), "{staged:?}"),
        }
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 0);
    }
    Ok(())
}

/// With the remote away and a note open, no branch of the device merges with
/// another, whichever of the two wrote: the pull is refused, says what for and
/// that it may be tried again, and moves neither head. With the remote there it
/// settles, and goes through.
#[dialog_common::test]
async fn it_merges_no_head_with_a_note_open() -> Result<()> {
    let (branch, env) = part().await?;
    save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
    let draft = branch
        .subject()
        .branch("draft")
        .open()
        .perform(&env)
        .await?;
    pull(&draft, &branch, &env).await?;
    save(&draft, &env, says("id:7", text(2), Cardinality::Many)?).await?;

    env.offline(true);
    save(
        &branch,
        &env,
        says("id:1200", text(1200), Cardinality::Many)?,
    )
    .await?;
    let heads = (draft.revision(), branch.revision());
    for (into, from) in [(&draft, &branch), (&branch, &draft)] {
        let refused = pull(into, from, &env).await;
        let error = refused.expect_err("a note is open");
        assert!(error.unfetched(), "{error:?}");
        let PullError::Unsettled { branch, facts, .. } = &error else {
            panic!("{error:?}");
        };
        assert_eq!(
            (branch.as_str(), facts.as_str()),
            ("main", "(id:1200 note/text)")
        );
        into.refresh(&env).await?;
        from.refresh(&env).await?;
    }
    assert_eq!((draft.revision(), branch.revision()), heads);

    env.offline(false);
    pull(&draft, &branch, &env).await?;
    assert_eq!(branch.unlooked().noted(&env).await?.len(), 0);
    assert_eq!(held(&draft, &env, "id:1200").await?, [text(1200)]);
    assert_eq!(held(&draft, &env, "id:7").await?.len(), 3);
    Ok(())
}

/// A pull that only steps forward, and a push to another branch of the device,
/// merge nothing, so they go through with the remote away. The branch that got
/// the head finds the note open, and settles it when it syncs.
#[dialog_common::test]
async fn it_hands_a_head_with_a_note_open_to_another_branch() -> Result<()> {
    for pushes in [false, true] {
        let ((other, there), (branch, env)) = devices().await?;
        save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
        let sibling = branch
            .subject()
            .branch("sibling")
            .open()
            .perform(&env)
            .await?;
        branch.push_to(&sibling).perform(&env).await?;
        branch.push().to(&sibling).perform(&env).await?;
        sibling.refresh(&env).await?;
        pull(&sibling, &branch, &env).await?;
        let side = other
            .subject()
            .branch("side")
            .open()
            .perform(&there)
            .await?;
        side.pull(Download::MinimalRanges)
            .from(&other)
            .perform(&there)
            .await?;
        write_much(&side, &there).await?;

        env.offline(true);
        save(
            &branch,
            &env,
            says("id:1300", text(1300), Cardinality::Many)?,
        )
        .await?;
        if pushes {
            branch.push().to(&sibling).perform(&env).await?;
        } else {
            sibling
                .pull(Download::MinimalRanges)
                .from(&branch)
                .perform(&env)
                .await?;
        }
        sibling.refresh(&env).await?;
        assert_eq!(sibling.revision(), branch.revision());
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 1);
        env.offline(false);
        take_out(&sibling, &env, "id:1300", text(1300)).await?;

        let remote = remote_of(&branch, &env).await?;
        let pull = sibling.pull(Download::MinimalRanges);
        pull.from(remote.clone()).perform(&env).await?;
        sibling.refresh(&env).await?;
        sibling.push().to(remote).perform(&env).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 0);
        let remote = remote_of(&other, &there).await?;
        side.pull(Download::MinimalRanges)
            .from(remote)
            .perform(&there)
            .await?;
        assert_eq!(held(&side, &there, "id:1300").await?, []);
    }
    Ok(())
}

/// Two handles of a branch that save at once each keep their note.
#[dialog_common::test]
async fn it_keeps_the_notes_of_two_handles_that_save_at_once() -> Result<()> {
    let (branch, env) = part().await?;
    save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
    let beside = branch.subject().branch("main").open().perform(&env).await?;
    env.offline(true);
    let (one, two) = join(
        save(&branch, &env, says("aa:one", text(1), Cardinality::Many)?),
        save(&beside, &env, says("aa:two", text(2), Cardinality::Many)?),
    )
    .await;
    // One may lose the head to the other, and is then saved again.
    if one.is_err() {
        branch.refresh(&env).await?;
        save(&branch, &env, says("aa:one", text(1), Cardinality::Many)?).await?;
    }
    if two.is_err() {
        beside.refresh(&env).await?;
        save(&beside, &env, says("aa:two", text(2), Cardinality::Many)?).await?;
    }
    let noted = branch.unlooked().noted(&env).await?;
    let keys: BTreeSet<Vec<u8>> = noted.iter().map(|note| note.key().to_vec()).collect();
    assert_eq!(keys.len(), 2);
    Ok(())
}

/// A pull or a push through a handle whose branch another one moved fails as a
/// pull through a stale handle always has, and goes through after a refresh. It
/// does not judge for ever the head that this handle still knows.
#[dialog_common::test]
async fn it_refuses_to_settle_through_a_stale_handle() -> Result<()> {
    for pushes in [false, true] {
        let ((other, there), (branch, env)) = devices().await?;
        save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
        save(&other, &there, says("id:9", text(1), Cardinality::Many)?).await?;
        other.push().perform(&there).await?;
        env.offline(true);
        let again = says("id:1200", text(1200), Cardinality::Many)?;
        save(&branch, &env, again).await?;
        env.offline(false);
        let writer = branch.subject().branch("main").open();
        let writer = writer.perform(&env).await?;
        save(
            &writer,
            &env,
            says("aa:between", text(3), Cardinality::Many)?,
        )
        .await?;

        if pushes {
            let Err(PushError::Unsettled(refused)) = branch.push().perform(&env).await else {
                bail!("a push through a stale handle settled");
            };
            assert!(matches!(
                *refused,
                PullError::Publish(PublishError::VersionMismatch { .. })
            ));
        } else {
            let refused = branch.pull(Download::MinimalRanges).perform(&env).await;
            assert!(matches!(
                refused,
                Err(PullError::Publish(PublishError::VersionMismatch { .. }))
            ));
        }
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 1);

        branch.refresh(&env).await?;
        branch.pull(Download::MinimalRanges).perform(&env).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 0);
        for (of, is) in [("aa:between", 3), ("id:1200", 1200), ("id:9", 1)] {
            assert!(held(&branch, &env, of).await?.contains(&text(is)), "{of}");
        }
    }
    Ok(())
}

/// A handle that found no note open looks again once its branch steps to a head
/// that holds such a write without what settled it. If it did not, what it takes
/// out there would come back from the remote.
#[dialog_common::test]
async fn it_looks_again_at_a_head_it_stepped_to() -> Result<()> {
    looks_again(devices().await?).await
}

/// The same on the filesystem, where another handle finds only what was written.
///
/// Native only, as the filesystem provider is. In the browser
/// [`it_looks_again_at_a_head_it_stepped_to`] runs over the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_looks_again_at_a_head_it_stepped_to_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let device = filesystem_session_with_peer(root.path()).await?;
    looks_again(beside(texts(ENTITIES)?, device).await?).await
}

async fn looks_again<S: PeerSpace>(
    ((other, there), (main, env)): ((Branch, Env), (Branch, Env<S>)),
) -> Result<()> {
    save(&main, &env, says("id:7", text(1), Cardinality::Many)?).await?;
    main.push().perform(&env).await?;
    let (sibling, later) = (
        main.subject()
            .branch("sibling")
            .open()
            .perform(&env)
            .await?,
        main.subject().branch("later").open().perform(&env).await?,
    );
    for (into, from) in [(&sibling, &main), (&later, &sibling)] {
        pull(into, from, &env).await?;
        into.refresh(&env).await?;
    }
    let remote = remote_of(&main, &env).await?;

    env.offline(true);
    let again = says("id:1200", text(1200), Cardinality::Many)?;
    save(&main, &env, again).await?;
    pull(&sibling, &main, &env).await?;
    sibling.refresh(&env).await?;
    assert_eq!(sibling.revision(), main.revision());
    env.offline(false);
    main.pull(Download::MinimalRanges).perform(&env).await?;
    assert_eq!(main.unlooked().noted(&env).await?.len(), 0);
    let looks = later.pull(Download::MinimalRanges).from(remote.clone());
    looks.perform(&env).await?;
    later.refresh(&env).await?;

    pull(&later, &sibling, &env).await?;
    later.refresh(&env).await?;
    assert_eq!(later.revision(), sibling.revision());
    take_out(&later, &env, "id:1200", text(1200)).await?;
    let pull = later.pull(Download::MinimalRanges).from(remote.clone());
    pull.perform(&env).await?;
    later.refresh(&env).await?;
    later.push().to(remote).perform(&env).await?;
    for _ in 0..2 {
        exchange(&main, &env).await?;
        exchange(&other, &there).await?;
    }
    for device in [&main, &later] {
        assert_eq!(held(device, &env, "id:1200").await?, []);
    }
    assert_eq!(held(&other, &there, "id:1200").await?, []);
    Ok(())
}

/// The nodes that a save with the remote away looked for and did not have.
async fn looked_for(
    branch: &Branch,
    env: &Env,
    changes: Changes,
) -> Result<Vec<dialog_common::Blake3Hash>> {
    let before = env.asked();
    save(branch, env, changes).await?;
    let mut missing = Vec::new();
    for name in env.asked().difference(&before) {
        let read = nodes::Read::<CorpusNode>::new(branch.subject(), name.clone());
        if read.locally().perform(env).await?.is_none() {
            missing.push(name.clone());
        }
    }
    Ok(missing)
}

/// What stood at a key can be gone for good: the remote lost that part of the
/// tree, or has other bytes for it. That costs the one note. It is set aside and
/// a query says so, the other is settled, and the device syncs from then on.
/// While the remote does not answer nothing is set aside.
#[dialog_common::test]
async fn it_sets_aside_a_note_whose_tree_no_remote_has() -> Result<()> {
    for fault in [Fault::Absent, Fault::Tampered] {
        let ((other, there), (branch, env)) = devices().await?;
        save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
        env.offline(true);
        let gone = says("id:1200", text(1200), Cardinality::Many)?;
        let gone = looked_for(&branch, &env, gone).await?;
        assert!(!gone.is_empty(), "the save looked for nothing");
        save(&branch, &env, says("id:500", text(500), Cardinality::Many)?).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 2);
        let refused = branch.push().perform(&env).await;
        let Err(PushError::Unsettled(refused)) = refused else {
            bail!("a push with the remote away went through");
        };
        assert!(refused.unfetched());
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 2);

        env.offline(false);
        for node in &gone {
            env.fault(node.clone(), fault);
        }
        branch.pull(Download::MinimalRanges).perform(&env).await?;
        branch.push().perform(&env).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 0, "{fault:?}");
        for handle in ["main", "beside"] {
            // The other branch never held the write, and has nothing to say.
            let handle = branch.subject().branch(handle).open();
            let handle = handle.perform(&env).await?;
            let report = handle.query();
            let report = report.select(unsettled()?).perform(&env).try_vec().await?;
            let about: Vec<String> = report
                .iter()
                .map(|row| row.this_uri().to_string())
                .collect();
            let wanted: &[&str] = if handle.name() == "main" {
                &["id:1200"]
            } else {
                &[]
            };
            assert_eq!(about, wanted, "{fault:?}");
        }

        // No sync waits for it, and both devices go on.
        save(&branch, &env, says("aa:after", text(2), Cardinality::Many)?).await?;
        branch.push().perform(&env).await?;
        other.pull(Download::MinimalRanges).perform(&there).await?;
        other.refresh(&there).await?;
        for of in [("aa:after", 2), ("id:1200", 1200), ("id:500", 500)] {
            assert_eq!(held(&other, &there, of.0).await?, [text(of.1)]);
        }
    }
    Ok(())
}

/// The other device wrote too, and this one nothing but the save over the lost
/// part. A merge that starts from the tree at the remote would write that save
/// into it, and look where it lands: it starts from the tree here.
#[dialog_common::test]
async fn it_takes_in_what_others_wrote_though_a_part_of_the_tree_is_lost() -> Result<()> {
    for fault in [Fault::Absent, Fault::Tampered] {
        let ((other, there), (branch, env)) = devices().await?;
        save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
        sync([(&branch, &env), (&other, &there)]).await?;
        env.offline(true);
        let mine = says("id:1300", text(1), Cardinality::Many)?;
        let gone = looked_for(&branch, &env, mine).await?;
        assert!(!gone.is_empty(), "the save looked for nothing");
        env.offline(false);
        for node in &gone {
            env.fault(node.clone(), fault);
        }

        for (at, theirs) in ["zz:theirs", "zz:more"].into_iter().enumerate() {
            save(&other, &there, says(theirs, text(at), Cardinality::Many)?).await?;
            exchange(&other, &there).await?;
            exchange(&branch, &env).await?;
            assert_eq!(held(&branch, &env, theirs).await?, [text(at)]);
        }
        assert_eq!(branch.unlooked().aside().len(), 1);
        exchange(&other, &there).await?;
        let mut both = held(&other, &there, "id:1300").await?;
        both.sort_by_key(|value| format!("{value:?}"));
        assert_eq!(both, [text(1), text(1300)]);
    }
    Ok(())
}

/// A read finds a remote through the branches that are open. With none open that
/// tracks one, "not found" says nothing: the pull between two others is refused
/// as with the remote away, and the note stays for the branch that can settle it.
#[dialog_common::test]
async fn it_keeps_a_note_while_there_is_no_remote_to_ask() -> Result<()> {
    let ((other, there), (main, env)) = devices().await?;
    save(&main, &env, says("id:7", text(1), Cardinality::Many)?).await?;
    let side = other.subject().branch("side").open();
    let side = side.perform(&there).await?;
    pull(&side, &other, &there).await?;
    write_much(&side, &there).await?;
    let sibling = main.subject().branch("sibling").open();
    let sibling = sibling.perform(&env).await?;
    let third = main.subject().branch("third").open().perform(&env).await?;
    for branch in [&sibling, &third] {
        pull(branch, &main, &env).await?;
        branch.refresh(&env).await?;
    }
    save(&third, &env, says("id:7", text(2), Cardinality::Many)?).await?;

    env.offline(true);
    let again = says("id:1300", text(1300), Cardinality::Many)?;
    save(&main, &env, again).await?;
    pull(&sibling, &main, &env).await?;
    sibling.refresh(&env).await?;
    env.offline(false);
    let subject = main.subject();
    drop(main);
    let stood = third.revision();
    let refused = pull(&third, &sibling, &env).await;
    let refused = refused.expect_err("there is no remote to ask");
    assert!(matches!(refused, PullError::Unsettled { .. }), "{refused}");
    assert!(refused.unfetched());
    third.refresh(&env).await?;
    assert_eq!(third.revision(), stood);
    assert_eq!(third.unlooked().noted(&env).await?.len(), 1);
    assert_eq!(third.unlooked().aside().len(), 0);

    let main = subject.branch("main").open().perform(&env).await?;
    take_out(&main, &env, "id:1300", text(1300)).await?;
    main.push().perform(&env).await?;
    let remote = remote_of(&other, &there).await?;
    let from_remote = side.pull(Download::MinimalRanges).from(remote.clone());
    from_remote.perform(&there).await?;
    side.refresh(&there).await?;
    side.push().to(remote).perform(&there).await?;
    exchange(&main, &env).await?;
    assert_eq!(held(&side, &there, "id:1300").await?, []);
    assert_eq!(held(&main, &env, "id:1300").await?, []);
    Ok(())
}

/// "Not found" is not the last word: a remote that a space is still being copied
/// to, or that is restored, has the block later. What was set aside is settled by
/// the pull after that, and comes to what it would have come to at first, also
/// where a line that still held the older write was merged in between.
#[dialog_common::test]
async fn it_settles_what_was_set_aside_once_its_tree_turns_up() -> Result<()> {
    for taken_out in [true, false] {
        let ((other, there), (branch, env)) = devices().await?;
        save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
        let side = other.subject().branch("side").open();
        let side = side.perform(&there).await?;
        pull(&side, &other, &there).await?;
        write_much(&side, &there).await?;
        let remote = remote_of(&other, &there).await?;
        let from_remote = async || -> Result<()> {
            let pull = side.pull(Download::MinimalRanges).from(remote.clone());
            pull.perform(&there).await?;
            side.refresh(&there).await?;
            Ok(())
        };

        env.offline(true);
        let again = says("id:1300", text(1300), Cardinality::Many)?;
        let gone = looked_for(&branch, &env, again).await?;
        assert!(!gone.is_empty(), "the save looked for nothing");
        if taken_out {
            take_out(&branch, &env, "id:1300", text(1300)).await?;
        }
        env.offline(false);
        for node in &gone {
            env.fault(node.clone(), Fault::Absent);
        }
        exchange(&branch, &env).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 0);
        assert_eq!(branch.unlooked().aside().len(), 1);
        from_remote().await?;
        assert_eq!(held(&side, &there, "id:1300").await?, [text(1300)]);
        side.push().to(remote.clone()).perform(&there).await?;
        exchange(&branch, &env).await?;
        assert_eq!(branch.unlooked().aside().len(), 1);

        env.heal();
        exchange(&branch, &env).await?;
        assert_eq!(branch.unlooked().aside().len(), 0);
        let report = branch.query();
        let report = report.select(unsettled()?).perform(&env).try_vec().await?;
        assert_eq!(report.len(), 0);
        from_remote().await?;
        if !taken_out {
            assert_eq!(held(&side, &there, "id:1300").await?, [text(1300)]);
            take_out(&branch, &env, "id:1300", text(1300)).await?;
            exchange(&branch, &env).await?;
            from_remote().await?;
        }
        assert_eq!(held(&branch, &env, "id:1300").await?, []);
        assert_eq!(held(&side, &there, "id:1300").await?, []);
    }
    Ok(())
}

/// What was made with the remote away is in a list at once: in a query, and in
/// one that is kept and is told of the change alone. The part of the tree where
/// the rest of what the entity says would lie is not here, and the list needs
/// nothing of it.
#[dialog_common::test]
async fn it_lists_what_was_made_with_the_remote_away() -> Result<()> {
    for cardinality in [Cardinality::One, Cardinality::Many] {
        let ((other, there), (branch, env)) = devices().await?;
        let title = |of: &str, at: usize| -> Result<Changes> {
            let mut changes = Changes::new();
            changes.associate("doc/title".parse()?, of.parse()?, text(at), cardinality);
            Ok(changes)
        };
        let titles = || {
            let name = match cardinality {
                Cardinality::One => "one",
                Cardinality::Many => "many",
            };
            texts_of("doc/title", name)
        };
        for at in 0..10 {
            save(&other, &there, title(&format!("id:{}", at * 50), at)?).await?;
        }
        other.push().perform(&there).await?;
        branch.pull(Download::QueriedRanges).perform(&env).await?;
        branch.refresh(&env).await?;
        let mut kept = branch.subscribe(titles()?);
        kept.poll(&env).await?;
        assert_eq!(kept.results().len(), 10);
        save(&branch, &env, title("id:7", 7)?).await?;
        kept.poll(&env).await?;

        env.offline(true);
        for (made, of) in ["id:777", "id:1333"].into_iter().enumerate() {
            save(&branch, &env, title(of, 777)?).await?;
            assert_eq!(branch.unlooked().noted(&env).await?.len(), made + 1);
            kept.poll(&env).await?;
            let asked = branch.query();
            let asked = asked.select(titles()?).perform(&env).try_vec().await?;
            for rows in [kept.results(), &asked] {
                assert_eq!(rows.len(), 12 + made);
                assert!(rows.iter().any(|row| row.this_uri() == of));
            }
        }
    }
    Ok(())
}

/// A query for `dialog.fact/unsettled`.
fn unsettled() -> Result<ConceptQuery> {
    texts_of("dialog.fact/unsettled", "many")
}

/// A query for the entities with a text of the attribute `the`, as `value`.
fn texts_of(the: &str, cardinality: &str) -> Result<ConceptQuery> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery {
        predicate: serde_json::from_value(serde_json::json!({ "with": {
            "value": { "the": the, "as": "text:", "cardinality": cardinality }
        }}))?,
        terms,
    })
}

/// With the remote away the root of the tree takes what is saved until it is
/// full, and then has to move it down into parts that are not here: every save
/// from then on is refused (#2315). What was saved before stays, and the next
/// sync brings it to the other device. A save with the remote there makes room,
/// and then they land with the remote away again.
///
/// Nothing stood where these were written, so once that is settled no note of
/// them stays.
#[dialog_common::test]
async fn it_keeps_what_was_saved_once_the_root_is_full() -> Result<()> {
    let ((other, there), (branch, env)) = devices().await?;
    save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
    let one = async |at: usize| {
        let of = format!("id:{}x", at * 7919 % ENTITIES);
        let saved = save(&branch, &env, says(&of, text(at), Cardinality::Many)?).await;
        anyhow::Ok((of, saved))
    };
    env.offline(true);
    let mut kept = Vec::new();
    let refused = loop {
        let at = kept.len();
        ensure!(at < 200, "no save was refused");
        match one(at).await? {
            (of, Ok(())) => kept.push((of, text(at))),
            (_, Err(refused)) => break refused,
        }
    };
    assert!(refused.unfetched(), "{refused}");
    let (_, again) = one(kept.len() + 1).await?;
    let again = again.err().context("the root has room again")?;
    assert!(again.unfetched(), "{again}");

    env.offline(false);
    sync([(&branch, &env), (&other, &there)]).await?;
    for (of, is) in &kept {
        assert_eq!(held(&branch, &env, of).await?, slice::from_ref(is));
        assert_eq!(held(&other, &there, of).await?, slice::from_ref(is));
    }
    let head = branch.revision().context("a head")?;
    let fresh = branch.subject().branch("main").open();
    let fresh = fresh.perform(&env).await?;
    let standing = fresh.unlooked().standing(&head.tree, &env).await?;
    assert!(standing.is_empty(), "{standing:?}");

    one(kept.len()).await?.1?;
    env.offline(true);
    one(kept.len() + 1).await?.1?;
    Ok(())
}

/// A pull settles the branch of this device that it takes from, in a commit
/// there. One that somebody else makes on that branch at the same moment stays:
/// whichever lands first, the branch holds both. Which does is up to the
/// machine, so the pull begins at many points of the save;
/// `it_refuses_to_settle_through_a_stale_handle` fixes the order.
#[dialog_common::test]
async fn it_keeps_a_commit_made_on_the_source_while_a_pull_settles_it() -> Result<()> {
    for turns in [0, 1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233, 377] {
        let (branch, env) = part().await?;
        save(&branch, &env, says("id:7", text(1), Cardinality::Many)?).await?;
        let draft = branch.subject().branch("draft").open();
        let draft = draft.perform(&env).await?;
        save(&draft, &env, says("aa:own", text(2), Cardinality::Many)?).await?;
        env.offline(true);
        let again = says("id:1200", text(1200), Cardinality::Many)?;
        save(&branch, &env, again).await?;
        env.offline(false);

        let writer = branch.subject().branch("main").open();
        let writer = writer.perform(&env).await?;
        let between = async {
            loop {
                let between = says("aa:between", text(3), Cardinality::Many)?;
                match save(&writer, &env, between).await {
                    Err(CommitError::Publish(PublishError::VersionMismatch { .. })) => {
                        writer.refresh(&env).await?;
                    }
                    saved => break anyhow::Ok(saved?),
                }
            }
        };
        // The save has come `turns` far when the pull begins.
        let pulling = async {
            for _ in 0..turns {
                yield_once().await;
            }
            pull(&draft, &branch, &env).await
        };
        let (saved, pulled) = join(between, pulling).await;
        pulled?;
        saved?;

        branch.refresh(&env).await?;
        draft.refresh(&env).await?;
        assert_eq!(branch.unlooked().noted(&env).await?.len(), 0);
        assert_eq!(held(&branch, &env, "aa:between").await?, [text(3)]);
        for device in [&branch, &draft] {
            assert_eq!(held(device, &env, "id:1200").await?, [text(1200)]);
        }
    }
    Ok(())
}

/// The notes are kept on the filesystem as in memory: another handle finds
/// them, and once they are settled finds by which commit.
///
/// Native only, as the filesystem provider is. In the browser every other test
/// here runs over the volatile one.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_its_notes_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let mut heads = Vec::new();
    for of in ["id:1", "id:2"] {
        let commit = branch
            .transaction()
            .integrate(says(of, text(1), Cardinality::Many)?);
        commit.commit().publish().perform(&session).await?;
        branch.refresh(&session).await?;
        heads.push(branch.revision().context("a head")?);
    }
    let key = dialog_corpus::Key::from(vec![0, 1, 2]);
    let note = Unlooked::new(&heads[0].tree, &key, heads[0].version());
    let notes = BTreeSet::from([note.clone()]);
    branch.unlooked().add(notes.clone(), &session).await?;

    let beside = repo.branch("beside").open().perform(&session).await?;
    assert_eq!(beside.unlooked().noted(&session).await?, notes);
    let by = heads[1].version();
    let notes = [note];
    let settled = beside.unlooked().settle(&notes, &[], by, &session);
    settled.await?;
    assert_eq!(branch.unlooked().noted(&session).await?.len(), 0);
    let standing = branch.unlooked().standing(&heads[1].tree, &session).await?;
    let [noted] = standing.as_slice() else {
        bail!("one note was settled");
    };
    assert_eq!(noted.by, BTreeSet::from([by]));
    Ok(())
}
