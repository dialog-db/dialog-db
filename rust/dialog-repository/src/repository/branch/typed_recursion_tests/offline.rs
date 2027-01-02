//! That a rule is committed on a replica holding part of the rules, with
//! its remote gone: the check on typed recursions reads the rules the
//! written ones may recur through, and what it cannot fetch is no reason
//! to refuse a commit.
//!
//! Native only: the replicas share a remote on the filesystem, as those of
//! `stack::separate_stores_tests` do. The check itself runs on wasm in the
//! other cases of this suite; what differs here is where blocks come from.

use std::fs;

use super::caused::refused_for;
use super::remote::Shared;
use super::*;
use crate::{Entry, Report, Resolved, Route, Tracking};

/// `to` from `from`, as [`copy`] derives it, of the entities whose `x/note`
/// is a text too long to be stored in the tree: neither is the body of the
/// rule, which a pull of the ranges a replica reads leaves behind.
fn long(to: &str, from: &str) -> Result<DeductiveRule> {
    Order::Written.rule(serde_json::json!({
        "deduce": { "with": { "v": field(to, None) } },
        "when": [{
            "assert": { "with": { "value": field(from, None) } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "v" } }
            }
        }, {
            "assert": { "with": { "note": field("x/note", Some("text:")) } },
            "where": { "this": { "?": { "name": "this" } }, "note": "z".repeat(1 << 14) }
        }]
    }))
}

/// Commit `rules`, and what the commit reports.
async fn reported<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rules: &[&DeductiveRule],
) -> Result<Vec<Entry>> {
    let report = Report::default();
    let mut transaction = branch.transaction().reporting(&report);
    for rule in rules {
        transaction = transaction.assert((*rule).clone());
    }
    transaction.commit().publish().perform(operator).await?;
    Ok(report.entries())
}

/// Leave `branch` no remote to read a block from.
async fn lose<S: PeerSpace>(branch: &Branch, operator: &Peer<S, Session>) -> Result<()> {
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
    let tracking = branch.tracking().checkpoint();
    tracking.publish(lost, operator).await?;
    Ok(())
}

/// Rules enough that a pull by reference leaves most of what lists them.
const MANY: usize = 400;

/// `the` of what holds an `own/v` and an `own/note`, unless it holds the same
/// `the` and that note.
fn testing_itself(the: &str) -> Result<DeductiveRule> {
    Order::Written.rule(serde_json::json!({
            "deduce": { "with": { "v": field(the, None) } },
            "when": [{
                "assert": { "with": { "value": field("own/v", None), "note": field("own/note", None) } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "v" } },
                    "note": { "?": { "name": "note" } }
                }
            }],
            "unless": [{
                "assert": { "with": { "value": field(the, None), "note": field("own/note", None) } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "value": { "?": { "name": "v" } },
                    "note": { "?": { "name": "note" } }
                }
            }]
        }))
}

/// A replica pulled a branch of many rules by reference, and its remote is
/// gone. A rule that tests for what it concludes itself is refused where the
/// replica can say the branch does not have it. Where the blocks that say so
/// are not held, one the replica can write lands, and the report says that it
/// was not checked. Most are not written, as the blocks they go into are not
/// held either. With the remote back the one that landed is set aside, and
/// the next is refused.
async fn itself_scenario<S: PeerSpace>(
    (owner, owner_profile): (Peer<S, Session>, Peer<S>),
    (operator, profile): (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let shared = Shared::new(&owner, &owner_profile).await?;
    let main = &shared.main;
    let many: Vec<DeductiveRule> = (0..MANY)
        .map(|at| copy(Order::Written, &format!("many{at}/v"), None, "x/v", None))
        .collect::<Result<_>>()?;
    install(main, &owner, &many.iter().collect::<Vec<_>>()).await?;
    main.push().perform(&owner).await?;
    let branch = shared.replica(&owner, &operator, &profile).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;
    // What the replica did while it had a remote: a read, and a write.
    read(&branch, &operator, "x/v", None).await?;
    let more = copy(Order::Written, "own/z", None, "own/y", None)?;
    install(&branch, &operator, &[&more]).await?;
    let reached = branch.tracking().content().expect("it pulled");
    lose(&branch, &operator).await?;

    let own = testing_itself("own/t")?;
    let before = branch.revision();
    let refused = install(&branch, &operator, &[&own]).await;
    let itself = |refused: &Result<(), CommitError>, of: &DeductiveRule| {
        assert!(
            matches!(
                refused,
                Err(CommitError::InvalidRule {
                    rule,
                    reason: RuleError::TestsItself { .. },
                }) if *rule == of.this()
            ),
            "{refused:?}"
        );
    };
    itself(&refused, &own);
    assert_eq!(branch.revision(), before, "a refused commit writes nothing");

    let mut landed = None;
    for at in 0..MANY {
        let rule = testing_itself(&format!("many{at}/v"))?;
        match reported(&branch, &operator, &[&rule]).await {
            Ok(entries) => {
                let unchecked = Entry::RecursionUnchecked {
                    rules: vec![rule.this()],
                };
                assert!(entries.contains(&unchecked), "{at}: {entries:?}");
                landed = Some(rule);
                break;
            }
            Err(error) => {
                // Where the blocks that say so are held it is refused.
                let told = format!("{error:#}");
                assert!(
                    told.contains("offline") || told.contains("tests-itself: "),
                    "{at}: {told}"
                );
            }
        }
    }
    let landed = landed.expect("one the replica can write");

    let tracking = branch.tracking().checkpoint();
    tracking.publish(reached, &operator).await?;
    let (aside, _) = set_aside(&branch, &operator).await?;
    assert_eq!(aside, vec![landed.this()]);
    let next = testing_itself("many0/v")?;
    let next = match next == landed {
        true => testing_itself("many1/v")?,
        false => next,
    };
    itself(&install(&branch, &operator, &[&next]).await, &next);
    Ok(())
}

#[dialog_common::test]
async fn it_reports_a_rule_testing_itself_that_it_cannot_check_offline() -> Result<()> {
    itself_scenario(
        test_session_with_peer().await,
        test_session_with_peer().await,
    )
    .await
}

#[dialog_common::test]
async fn it_reports_a_rule_testing_itself_that_it_cannot_check_offline_on_filesystem() -> Result<()>
{
    let (owner, replica) = (tempfile::tempdir()?, tempfile::tempdir()?);
    itself_scenario(
        filesystem_session_with_peer(owner.path()).await?,
        filesystem_session_with_peer(replica.path()).await?,
    )
    .await
}

/// A replica pulled a branch by reference and read the rules of a cycle:
/// it holds those, and not the body of a rule apart from them. Its remote
/// gone, every rule it commits lands, one reading the rule it does not
/// hold among them, but the one typing the cycle twice, which is refused
/// and writes nothing. A commit whose check needed a rule not held says so
/// in its report, and one checked whole reports nothing. One closing a cycle
/// through a rule not held does not land unchecked: the commit has to read
/// that rule to know what its own set off, whatever the check does, and is
/// refused for the cycle once the remote is back.
async fn offline_scenario<S: PeerSpace>(
    (owner, owner_profile): (Peer<S, Session>, Peer<S>),
    (operator, profile): (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let shared = Shared::new(&owner, &owner_profile).await?;
    let main = &shared.main;
    let Program { i1, i2, r, t, .. } = Program::new(Order::Written)?;
    let apart = long("lib/b", "lib/a")?;
    install(main, &owner, &[&i1, &i2, &r, &apart]).await?;
    main.push().perform(&owner).await?;

    let branch = shared.replica(&owner, &operator, &profile).await?;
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

    let reached = branch.tracking().content();
    lose(&branch, &operator).await?;
    let failed = read(&branch, &operator, "lib/b", None).await;
    assert!(failed.is_err(), "a read of a rule not held: {failed:?}");

    let copied = |to: &str, from: &str| copy(Order::Written, to, None, from, None);
    for (rule, whole) in [
        (&copied("own/c", "own/d")?, true),
        (&copied("own/e", "own/a")?, true),
        (&copied("own/f", "lib/b")?, false),
    ] {
        let reported = reported(&branch, &operator, &[rule]).await?;
        let unchecked = Entry::RecursionUnchecked {
            rules: vec![rule.this()],
        };
        let expected = if whole { vec![] } else { vec![unchecked] };
        assert_eq!(reported, expected, "{rule:?}");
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

    // The text rule there already, as a peer's, and one more: every read
    // would leave it out, which what is held says.
    let integer = Some("integer:");
    let text = Some("text:");
    plant(&branch, &operator, &[&t]).await?;
    let before = branch.revision();
    let more = copy(Order::Written, "x/v", text, "x/m", text)?;
    let refused = install(&branch, &operator, &[&more]).await;
    assert_eq!(refused_for("offline", &refused), more.this());
    assert_eq!(branch.revision(), before, "a refused commit writes nothing");

    let closing = [
        &copy(Order::Written, "lib/a", integer, "lib/b", None)?,
        &copy(Order::Written, "lib/a", text, "x/s", text)?,
    ];
    let before = branch.revision();
    let offline = install(&branch, &operator, &closing).await;
    assert!(
        matches!(&offline, Err(CommitError::Induction(reason)) if reason.contains("offline")),
        "it cannot find what the rules set off: {offline:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");
    if let Some(reached) = reached {
        branch
            .tracking()
            .checkpoint()
            .publish(reached, &operator)
            .await?;
    }
    let refused = install(&branch, &operator, &closing).await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule {
                rule,
                reason: RuleError::TypedRecursion { .. }
            }) if closing.iter().any(|written| written.this() == *rule)
        ),
        "with the remote back it is checked: {refused:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");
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

/// A commit that cannot read a block of its replica is told from one whose
/// remote is silent ([`CommitError::unfetched`]), through the peer: the store
/// of the device fails here, and the remote would have answered.
#[dialog_common::test]
async fn it_tells_a_failing_store_of_this_device_from_a_silent_remote() -> Result<()> {
    let (own, root) = (tempfile::tempdir()?, tempfile::tempdir()?);
    let (owner, owner_profile) = filesystem_session_with_peer(own.path()).await?;
    let (operator, profile) = filesystem_session_with_peer(root.path()).await?;
    let shared = Shared::new(&owner, &owner_profile).await?;
    let write =
        |of: &str| -> Result<_> { Ok(the!("own/b").of(of.parse::<Entity>()?).is("b".to_string())) };
    let main = &shared.main;
    main.transaction()
        .assert(write("id:a")?)
        .commit()
        .publish()
        .perform(&owner)
        .await?;
    main.push().perform(&owner).await?;
    let branch = shared.replica(&owner, &operator, &profile).await?;
    branch
        .pull(Download::MinimalRanges)
        .perform(&operator)
        .await?;

    // Each directory of blocks this device keeps is a file now.
    let mut found = vec![root.path().to_path_buf()];
    let mut broken = Vec::new();
    while let Some(at) = found.pop() {
        if at.ends_with("archive/index") {
            broken.push(at.with_extension("kept"));
            fs::rename(&at, at.with_extension("kept"))?;
            fs::write(&at, "no directory")?;
            continue;
        }
        for entry in fs::read_dir(&at)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                found.push(entry.path());
            }
        }
    }
    assert!(!broken.is_empty(), "the peer keeps its blocks in files");
    let before = branch.revision();
    let commit = async || -> Result<_> {
        let staged = branch.transaction().assert(write("id:c")?);
        Ok(staged.commit().publish().perform(&operator).await)
    };
    let failed = commit().await?;
    assert!(
        matches!(&failed, Err(error) if !error.unfetched()),
        "the store failed: {failed:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");

    for kept in broken {
        let at = kept.with_extension("");
        fs::remove_file(&at)?;
        fs::rename(kept, at)?;
    }
    commit().await??;
    Ok(())
}
