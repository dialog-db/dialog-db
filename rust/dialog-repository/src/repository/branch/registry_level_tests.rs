//! The registry stays at the format level a release before reads (#2401):
//! that release opens no branch of a space whose registry is past it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_capability::identity::{Fields, MINTS, READS_UP_TO};
use dialog_corpus::{Cardinality, Changes, Update as _, Value};
use dialog_effects::authority::{Attest, Identify, OperatorExt as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use futures_util::stream;

#[cfg(not(target_arch = "wasm32"))]
use super::migrate_once_tests::{DEVICES, Store};
use super::twin_tests::{World, volatile};
#[cfg(not(target_arch = "wasm32"))]
use crate::CommitError;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::registry::{apply, forget, list, record, switch};
use crate::schema::{Branch as BranchConcept, Replica};
use crate::{Branch, Download, REGISTRY, RepositoryMemoryExt as _};

/// The registry of the space `branch` is of, read again.
async fn registry<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) -> Result<Branch> {
    let subject = Subject::from(branch.of().clone());
    Ok(subject.registry().open().perform(env).await?)
}

/// The level of the registry's head.
async fn level<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) -> Result<u64> {
    let head = registry(branch, env).await?.revision();
    Ok(head.context("a head of the registry")?.format.level()?)
}

/// A fact of the application, written to `branch`.
async fn write<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) -> Result<()> {
    let mut changes = Changes::new();
    let name = Value::String("Eve".into());
    changes.associate(
        "user/name".parse()?,
        "user:eve".parse()?,
        name,
        Cardinality::One,
    );
    let commit = branch.transaction().integrate(changes).commit();
    commit.publish().perform(env).await?;
    branch.refresh(env).await?;
    Ok(())
}

/// Whatever this release writes into the registry of the space `main` is of
/// leaves it at level 0, while a branch it writes to moves on.
async fn stays_scenario<S: PeerSpace>(main: &Branch, env: &Peer<S, Session>) -> Result<()> {
    let subject = Subject::from(main.of().clone());
    let identity = Identify.perform(env).await?;
    let replica = Replica::new(identity.profile().clone(), main.of().clone());
    let held = async || registry(main, env).await;

    for again in [false, true] {
        for name in ["beside", "other"] {
            record(&held().await?, &identity, name, env).await?;
            assert_eq!(level(main, env).await?, 0, "a branch made, {again}");
        }
        let beside = subject.branch("beside").open().perform(env).await?;
        let other = subject.branch("other").open().perform(env).await?;
        beside.set_upstream(main).perform(env).await?;
        assert_eq!(level(main, env).await?, 0, "an upstream set, {again}");
        beside.set_upstream(&other).perform(env).await?;
        assert_eq!(level(main, env).await?, 0, "and replaced, {again}");
        for name in ["other", "beside"] {
            let to = BranchConcept::new(&replica, name).this;
            switch(&held().await?, &identity, &to, env).await?;
            assert_eq!(level(main, env).await?, 0, "switched to {name}, {again}");
        }
        write(&beside, env).await?;
        let written = beside.revision().context("a head")?;
        assert_eq!(written.format.level()?, MINTS, "the branch itself moves on");
        assert_eq!(level(main, env).await?, 0, "a branch written, {again}");
        forget(&held().await?, &identity, "beside", env).await?;
        assert_eq!(level(main, env).await?, 0, "a branch deleted, {again}");
        let names = list(&held().await?, &identity, env).await?;
        let names: Vec<_> = names.into_iter().map(|branch| branch.name.0).collect();
        assert!(names.contains(&"other".to_string()), "{names:?}");
        assert!(!names.contains(&"beside".to_string()), "{names:?}");
    }
    Ok(())
}

/// A registry with no head yet begins at level 0: a space an earlier release
/// wrote can have one, where nothing was created and nothing is tracked.
#[dialog_common::test]
async fn it_leaves_the_registry_at_level_0_on_a_volatile_branch() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    stays_scenario(&main, &env).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_leaves_the_registry_at_level_0_on_a_volatile_branch` pins the same
/// scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_the_registry_at_level_0_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (env, peer) = filesystem_session_with_peer(root.path()).await?;
    let repo = test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    stays_scenario(&main, &env).await
}

/// The registry of the space 0.5.0 itself wrote. Its `main` moves on with
/// its migration, and the registry stays.
///
/// Native only, as the replica is: it is a directory of files. The web run
/// of `it_leaves_the_registry_at_level_0_on_a_volatile_branch` pins what
/// follows there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_leaves_the_registry_of_the_release_before_at_level_0() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let (main, env) = (store.branch("main").await?, &store.session);
    let before = main.revision().context("a head")?;
    assert_eq!(before.format.level()?, 0, "0.5.0 wrote it");
    stays_scenario(&main, env).await?;
    main.refresh(env).await?;
    assert_eq!(main.revision(), Some(before), "`main` is as it was");

    main.migrate().perform(env).await?;
    assert_eq!(level(&main, env).await?, 0, "`main` migrated");
    write(&main, env).await?;
    let written = main.revision().context("a head")?;
    assert_eq!(written.format.level()?, MINTS);
    assert_eq!(level(&main, env).await?, 0);
    Ok(())
}

/// The registry of a space only this release wrote is at the level of the one
/// before, and asks for no migration: an application's transaction on it lands,
/// and moves it on. So does one here under a head that says one is due, which a
/// raw write over level 0 leaves.
#[dialog_common::test]
async fn it_asks_no_migration_of_a_registry_this_release_began() -> Result<()> {
    for raw in [false, true] {
        let (env, peer) = test_session_with_peer().await;
        let repo = test_repo(&env, &peer).await;
        let main = repo.branch("main").open().perform(&env).await?;
        let identity = Identify.perform(&env).await?;
        record(&registry(&main, &env).await?, &identity, "beside", &env).await?;
        assert_eq!(level(&main, &env).await?, 0);

        let held = registry(&main, &env).await?;
        assert!(!held.needs_migration(&env).await?, "{raw}");
        if raw {
            let commit = held.commit(stream::empty()).allow_empty();
            let over = commit.perform(&env).await?;
            assert!(over.format.await_migration(), "minted over level 0");
            assert!(!held.needs_migration(&env).await?, "as before");
        }
        write(&held, &env).await?;
        assert_eq!(level(&main, &env).await?, MINTS);
        let held = registry(&main, &env).await?;
        assert!(!held.needs_migration(&env).await?, "{raw}, written");
        write(&held, &env).await?;
        let listed = list(&held, &identity, &env).await?;
        assert!(listed.iter().any(|branch| branch.name.0 == "beside"));
    }
    Ok(())
}

/// The registry of branches syncs while it is at the level of the release
/// before, where this release keeps it: its head says nothing of a migration.
#[dialog_common::test]
async fn it_syncs_a_registry_at_the_level_of_the_release_before() -> Result<()> {
    let world = World::new(1).await?;
    let us = world.replica("us", volatile().await?).await?;
    let them = world.replica("them", volatile().await?).await?;
    let mut heads = Vec::new();
    for device in [&us, &them] {
        let (session, main) = (&device.session, &device.branch);
        let subject = Subject::from(main.of().clone());
        let registry = subject.registry().open().perform(session).await?;
        let identity = Identify.perform(session).await?;
        record(&registry, &identity, "beside", session).await?;
        registry.refresh(session).await?;
        let there = device.remotes[0].repository().branch(REGISTRY).open();
        let there = there.perform(session).await?;
        registry
            .pull(Download::MinimalRanges)
            .from(&there)
            .perform(session)
            .await?;
        registry.refresh(session).await?;
        assert!(!registry.needs_migration(session).await?);
        registry.push().to(&there).perform(session).await?;
        let head = registry.revision().context("a head")?;
        there.publish(head.clone()).perform(session).await?;
        assert_eq!(there.revision(), Some(head.clone()));
        heads.push(head);
    }
    assert_eq!(heads[0].format.level()?, 0);
    assert_ne!(heads[0], heads[1], "the second one is a merge");
    Ok(())
}

/// An application on 0.5.0 wrote records of its own into the registry in a
/// transaction, which runs rules and leaves the mark that they ran. It is then
/// a branch like any other: it takes no transaction until it is migrated, and
/// moves on with that, before the branch it lists or after it. What it lists
/// stays, and is written on by both ways of writing.
///
/// Native only, as the replica is. The mark is written here as 0.5.0 leaves it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_migrates_a_registry_the_rules_of_the_release_before_ran_on() -> Result<()> {
    for registry_first in [false, true] {
        let store = Store::open(DEVICES).await?;
        let (main, env) = (store.branch("main").await?, &store.session);
        let identity = Identify.perform(env).await?;
        let names = async || {
            let held = registry(&main, env).await?;
            let listed = list(&held, &identity, env).await?;
            let mut names: Vec<_> = listed.into_iter().map(|branch| branch.name.0).collect();
            names.sort();
            anyhow::Ok(names)
        };
        record(&registry(&main, env).await?, &identity, "beside", env).await?;
        let held = registry(&main, env).await?;
        let before = held.revision().context("a head")?;
        assert_eq!(before.format.level()?, 0);
        assert!(!held.needs_migration(env).await?, "no rule ran on it");
        let cell = held.induction_cell();
        cell.resolve().perform(env).await?;
        cell.publish(before.clone()).perform(env).await?;

        let held = registry(&main, env).await?;
        assert!(held.needs_migration(env).await?);
        let listed = names().await?;
        let refused = write(&held, env).await.expect_err("refused");
        assert!(
            matches!(refused.downcast_ref(), Some(CommitError::NeedsMigration(_))),
            "{refused:?}"
        );
        assert_eq!(registry(&main, env).await?.revision(), Some(before));

        let order = match registry_first {
            true => [&held, &main],
            false => [&main, &held],
        };
        for branch in order {
            branch.migrate().perform(env).await?;
            branch.refresh(env).await?;
            assert!(!branch.needs_migration(env).await?);
            write(branch, env).await?;
        }
        assert_eq!(level(&main, env).await?, MINTS);
        assert_eq!(names().await?, listed);
        record(&registry(&main, env).await?, &identity, "other", env).await?;
        assert!(names().await?.contains(&"other".to_string()));
        assert_eq!(level(&main, env).await?, MINTS, "and never back");
        write(&registry(&main, env).await?, env).await?;
    }
    Ok(())
}

/// A rule that an application on 0.5.0 stored in the registry, on a device
/// that got it with a sync and never ran one there. Nothing refuses a write
/// there, as the head does not tell who wrote it. The rule is listed as one
/// this release does not read, with what cures it, and that does.
///
/// Native only, as the replica the rule is from is.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lists_a_rule_the_release_before_stored_in_a_registry() -> Result<()> {
    let store = Store::open(DEVICES).await?;
    let (main, env) = (store.branch("main").await?, &store.session);
    let stored = store.bodies(&main).await?;
    let (rule, body) = stored.into_iter().next().context("a rule")?;
    let mut changes = Changes::new();
    changes.associate(
        "dialog.rule/source".parse()?,
        rule.clone(),
        Value::Bytes(body),
        Cardinality::Many,
    );
    apply(&registry(&main, env).await?, changes, env).await?;
    assert_eq!(level(&main, env).await?, 0);

    let held = registry(&main, env).await?;
    assert!(!held.needs_migration(env).await?);
    let listed = store.invalid(&held).await?;
    let [(of, why)] = &listed[..] else {
        anyhow::bail!("{listed:?}");
    };
    assert_eq!(*of, rule);
    let cure = why.contains("`migrate`");
    assert!(why.starts_with("older: ") && cure, "{why}");

    held.migrate().perform(env).await?;
    let held = registry(&main, env).await?;
    assert_eq!(store.invalid(&held).await?, []);
    assert_eq!(store.bodies(&held).await?.len(), 1, "and is kept");
    Ok(())
}

/// A registry laid out as releases before 0.5 did is written on in the layout
/// of this one, which 0.5 writes too: it stays at level 0.
#[dialog_common::test]
async fn it_leaves_a_registry_it_lays_out_anew_at_level_0() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let identity = Identify.perform(&env).await?;
    let held = registry(&main, &env).await?;
    record(&held, &identity, "beside", &env).await?;
    held.rekey_storage(0)
        .perform(&env)
        .await?
        .context("laid out")?;
    assert_eq!(level(&main, &env).await?, 0);

    record(&held, &identity, "other", &env).await?;
    let held = registry(&main, &env).await?;
    assert!(!held.needs_migration(&env).await?, "laid out anew");
    assert_eq!(level(&main, &env).await?, 0);
    Ok(())
}

/// A registry past level 0 stays where it is, and one that takes a value the
/// release before does not store alike moves on.
#[dialog_common::test]
async fn it_moves_the_registry_on_with_what_the_release_before_misreads() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let identity = Identify.perform(&env).await?;
    let held = registry(&main, &env).await?;
    record(&held, &identity, "beside", &env).await?;
    assert_eq!(level(&main, &env).await?, 0);

    let mut changes = Changes::new();
    changes.associate(
        "dialog.branch/count".parse()?,
        "test:registry".parse()?,
        Value::UnsignedInt(1),
        Cardinality::One,
    );
    apply(&held, changes, &env).await?;
    assert_eq!(level(&main, &env).await?, MINTS);
    record(&held, &identity, "other", &env).await?;
    assert_eq!(level(&main, &env).await?, MINTS, "and never back");

    let mut head = held.revision().context("a head")?;
    head.format = Fields::at_level(READS_UP_TO);
    head.signature = Attest::new(head.payload()).perform(&env).await?;
    held.reset(head).perform_unchecked(&env).await?;
    record(&held, &identity, "third", &env).await?;
    assert_eq!(level(&main, &env).await?, READS_UP_TO);
    Ok(())
}

/// Only the registry stays: a peer's own records go into its state branch
/// through the same write, and that is a branch like any other.
#[dialog_common::test]
async fn it_moves_a_branch_that_is_no_registry_on() -> Result<()> {
    let (env, peer) = test_session_with_peer().await;
    let repo = test_repo(&env, &peer).await;
    let main = repo.branch("main").open().perform(&env).await?;
    let mut changes = Changes::new();
    changes.associate(
        "dialog.peer/name".parse()?,
        "test:peer".parse()?,
        Value::String("origin".into()),
        Cardinality::One,
    );
    apply(&main, changes, &env).await?;
    let head = main.revision().context("a head")?;
    assert_eq!(head.format.level()?, MINTS);
    Ok(())
}
