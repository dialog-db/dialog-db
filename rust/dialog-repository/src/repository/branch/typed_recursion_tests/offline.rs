//! That a rule is committed on a replica holding part of the rules, with
//! its remote gone: the check on typed recursions reads the rules the
//! written ones may recur through, and what it cannot fetch is no reason
//! to refuse a commit.
//!
//! Native only: the replicas share a remote on the filesystem, as those of
//! `stack::separate_stores_tests` do. The check itself runs on wasm in the
//! other cases of this suite; what differs here is where blocks come from.

use dialog_credentials::Credential;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::unique_name;
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;

use super::*;
use crate::RepositoryExt as _;
use crate::helpers::connect;
use crate::{Resolved, Route, SiteAddress, Tracking};

/// `to` from `from`, as [`copy`] derives it, of the entities whose `x/note`
/// is a text too long to be stored in the tree: neither is the body of the
/// rule, which a pull of the ranges a replica reads leaves behind.
fn long(to: &str, from: &str) -> Result<DeductiveRule> {
    Order::Written.rule(serde_json::json!({
        "deduce": { "with": { "v": field(to, None) } },
        "when": [{
            "assert": { "with": {
                "value": field(from, None),
                "note": field("x/note", Some("text:"))
            } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "v" } },
                "note": "z".repeat(1 << 14)
            }
        }]
    }))
}

/// A replica pulled a branch by reference and read the rules of a cycle:
/// it holds those, and not the body of a rule apart from them. Its remote
/// gone, every rule it commits lands, one reading the rule it does not
/// hold among them, but the one typing the cycle twice, which is refused
/// and writes nothing.
async fn offline_scenario<S: PeerSpace>(
    (owner, owner_profile): (Peer<S, Session>, Peer<S>),
    (operator, profile): (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let source = owner_profile
        .space(unique_name("offline-source"))
        .create()
        .perform(&owner)
        .await?;
    let location = Location::new(Directory::Temp, unique_name("offline-remote"));
    let site = FileSystem::open(&location).await?;
    source
        .did()
        .credential()
        .key("self")
        .save(Credential::Signer(source.credential().clone()))
        .perform(&site)
        .await?;
    let address = SiteAddress::Fs(FsAddress::new(location));
    let main = source.branch("main").open().perform(&owner).await?;
    let origin = connect("origin", address.clone(), source.did(), &owner).await?;
    main.set_upstream(origin.branch("main").open().perform(&owner).await?)
        .perform(&owner)
        .await?;
    let Program { i1, i2, r, t, .. } = Program::new(Order::Written)?;
    let apart = long("lib/b", "lib/a")?;
    install(&main, &owner, &[&i1, &i2, &r, &apart]).await?;
    main.push().perform(&owner).await?;

    let grant = source
        .access()
        .claim(&source)
        .delegate(profile.did())
        .perform(&owner)
        .await?;
    profile.access().save(grant).perform(&operator).await?;
    let replica = profile
        .space(unique_name("offline-replica"))
        .open()
        .perform(&operator)
        .await?;
    let origin = connect("origin", address, source.did(), &operator).await?;
    let branch = replica.branch("main").open().perform(&operator).await?;
    branch
        .set_upstream(origin.branch("main").open().perform(&operator).await?)
        .perform(&operator)
        .await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    // What the replica did while it had a remote: a read, and a write.
    read(&branch, &operator, "x/v", Some("integer:")).await?;
    let entity: Entity = "id:e".parse()?;
    branch
        .transaction()
        .assert(the!("own/b").of(entity).is("b".to_string()))
        .commit()
        .publish()
        .perform(&operator)
        .await?;

    let lost = Tracking {
        resolved: Some(Resolved {
            at: None,
            pulls: vec![Route::Unreachable {
                target: Entity::new()?,
                reason: "offline".into(),
            }],
            pushes: vec![],
        }),
        synced: vec![],
    };
    branch
        .tracking()
        .checkpoint()
        .publish(lost, &operator)
        .await?;
    let failed = read(&branch, &operator, "lib/b", None).await;
    assert!(failed.is_err(), "a read of a rule not held: {failed:?}");

    let copied = |to: &str, from: &str| copy(Order::Written, to, None, from, None);
    for rule in [
        &copied("own/c", "own/d")?,
        &copied("own/e", "own/a")?,
        &copied("own/f", "lib/b")?,
    ] {
        install(&branch, &operator, &[rule]).await?;
    }
    let before = branch.revision();
    let refused = install(&branch, &operator, &[&t]).await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule {
                rule,
                reason: RuleError::TypedRecursion { .. }
            }) if *rule == t.this()
        ),
        "a recursion of rules held: {refused:?}"
    );
    assert_eq!(branch.revision(), before, "a refused commit writes nothing");
    Ok(())
}

#[dialog_common::test]
async fn it_commits_a_rule_offline_beside_rules_it_does_not_hold() -> Result<()> {
    offline_scenario(
        test_session_with_peer().await,
        test_session_with_peer().await,
    )
    .await
}

#[dialog_common::test]
async fn it_commits_a_rule_offline_beside_rules_it_does_not_hold_on_filesystem() -> Result<()> {
    let (owner, replica) = (tempfile::tempdir()?, tempfile::tempdir()?);
    offline_scenario(
        filesystem_session_with_peer(owner.path()).await?,
        filesystem_session_with_peer(replica.path()).await?,
    )
    .await
}
