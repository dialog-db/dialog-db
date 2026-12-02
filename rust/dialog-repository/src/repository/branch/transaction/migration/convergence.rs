//! What a rule upgrade, or any migration that retracts an old form and
//! asserts a new one, does across replicas that sync.
//!
//! A retraction retires the versions of a fact its replica had seen. A
//! version another replica asserted that this one had not pulled is news
//! when it arrives, and stands, so an old form written elsewhere, before
//! or after the upgrade, survives it until the next upgrade, which is
//! why the upgrade is run again after a pull. Rules that read what a
//! migration commit changes fire in that commit, against what it
//! asserts and not what it retracts.

use super::*;
use crate::Download;
use dialog_corpus::{Changes, Instruction, Statement as _};
use dialog_peer::{Peer, PeerSpace, Session};

const RULE: [&str; 3] = [
    "dialog.rule/source",
    "dialog.rule/conclusion",
    "dialog.rule/reads",
];

async fn land<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: Vec<AttributeStatement>,
) -> Result<()> {
    let mut changes = Changes::new();
    for fact in facts {
        fact.assert(&mut changes);
    }
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

async fn upgraded<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<crate::RulesUpgraded> {
    let upgraded = branch.upgrade_rules().perform(session).await?;
    branch.refresh(session).await?;
    Ok(upgraded)
}

/// Pulls `a` from `b` and `b` from `a` until neither brings anything,
/// and says whether that happened within a few rounds.
async fn sync<S: PeerSpace>(a: &Branch, b: &Branch, session: &Peer<S, Session>) -> Result<bool> {
    for _ in 0..4 {
        let into_a = a
            .pull(Download::MinimalRanges)
            .from(b)
            .perform(session)
            .await?;
        let into_b = b
            .pull(Download::MinimalRanges)
            .from(a)
            .perform(session)
            .await?;
        if into_a.is_none() && into_b.is_none() {
            a.refresh(session).await?;
            b.refresh(session).await?;
            return Ok(true);
        }
    }
    Ok(false)
}

/// The rule facts stored under `old`, by attribute, for the ones that
/// hold any.
async fn left_under<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    old: &Entity,
) -> Result<Vec<&'static str>> {
    let mut left = Vec::new();
    for the in RULE {
        let selector = Selector::new().the(the.parse()?).of(old.clone());
        let stream = branch.claims().select(selector).perform(session).await?;
        let held = stream.collect::<Vec<_>>().await;
        if !held.is_empty() {
            left.push(the);
        }
    }
    Ok(left)
}

/// Two replicas each install `main`'s rule, neither having pulled the
/// other. `a` upgrades, and they sync: `b`'s copy of the old form is a
/// version `a` never saw, so `a`'s retraction does not retire it, and it
/// stands on both. The next upgrade re-installs it once, and after a
/// sync no rule fact is left under the old entity on either.
async fn an_old_form_written_unseen_survives_the_upgrade<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let old = stored_by_main("salary_from_bonus");
    let a = repo.branch("a").open().perform(session).await?;
    let b = repo.branch("b").open().perform(session).await?;
    land(&a, session, installed_by_main("salary_from_bonus")).await?;
    land(&b, session, installed_by_main("salary_from_bonus")).await?;

    let first = upgraded(&a, session).await?;
    assert_eq!(first.reinstalled.len(), 1);
    assert!(left_under(&a, session, &old).await?.is_empty());

    assert!(
        sync(&a, &b, session).await?,
        "mutual pulls reach a fixed point"
    );
    for (name, branch) in [("a", &a), ("b", &b)] {
        assert_eq!(
            left_under(branch, session, &old).await?,
            RULE.to_vec(),
            "{name}: b's copy of the old form stands, unseen by a's retraction"
        );
    }

    let second = upgraded(&a, session).await?;
    assert_eq!(second.reinstalled.len(), 1, "the surviving copy, once");
    assert!(
        sync(&a, &b, session).await?,
        "mutual pulls reach a fixed point"
    );
    for (name, branch) in [("a", &a), ("b", &b)] {
        assert!(
            left_under(branch, session, &old).await?.is_empty(),
            "{name}: no rule fact left under the old entity"
        );
    }
    Ok(())
}

/// A replica that pulled before the upgrade writes `main`'s rule again
/// afterwards, as the previous release would, and the upgraded replica
/// pulls it. The copy is inert there (the rule derives as it did), the
/// next upgrade re-installs it once, and after a sync no rule fact is
/// left under the old entity on either.
async fn an_old_form_a_stale_replica_writes_again_is_inert_until_the_next_upgrade<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let old = stored_by_main("salary_from_bonus");
    let alice: Entity = "id:alice".parse()?;
    let a = repo.branch("a").open().perform(session).await?;
    land(&a, session, installed_by_main("salary_from_bonus")).await?;
    a.transaction()
        .assert(unsigned("org/bonus", &alice, 500, Cardinality::Many))
        .commit()
        .publish()
        .perform(session)
        .await?;
    a.refresh(session).await?;
    let b = repo.branch("b").open().perform(session).await?;
    b.pull(Download::MinimalRanges)
        .from(&a)
        .perform(session)
        .await?;
    b.refresh(session).await?;

    assert_eq!(upgraded(&a, session).await?.reinstalled.len(), 1);
    land(&b, session, installed_by_main("salary_from_bonus")).await?;
    a.pull(Download::MinimalRanges)
        .from(&b)
        .perform(session)
        .await?;
    a.refresh(session).await?;

    assert_eq!(
        left_under(&a, session, &old).await?,
        RULE.to_vec(),
        "the stale copy arrived"
    );
    assert_eq!(
        salary_in(&a, session, &alice).await?,
        vec![500],
        "the stale copy is inert beside the upgraded rule"
    );

    assert_eq!(upgraded(&a, session).await?.reinstalled.len(), 1);
    assert!(
        sync(&a, &b, session).await?,
        "mutual pulls reach a fixed point"
    );
    for (name, branch) in [("a", &a), ("b", &b)] {
        assert!(
            left_under(branch, session, &old).await?.is_empty(),
            "{name}: no rule fact left under the old entity"
        );
        assert_eq!(
            salary_in(branch, session, &alice).await?,
            vec![500],
            "{name}"
        );
    }
    Ok(())
}

/// `org/salary` of `of`, read under cardinality many, sorted.
async fn salary_in<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &Entity,
) -> Result<Vec<u64>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "salary": { "the": "org/salary", "as": "natural:", "cardinality": "many" }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
    terms.insert("salary".to_string(), Term::<Any>::var("salary"));
    let rows: Vec<ConceptConclusion> = branch
        .select(ConceptQuery { predicate, terms })
        .perform(session)
        .try_vec()
        .await?;
    let mut read: Vec<u64> = rows
        .iter()
        .map(|row| row.get::<u64>("salary"))
        .collect::<Result<_, _>>()?;
    read.sort();
    Ok(read)
}

/// A user's inductive rule reads a definition, `app/def`, and concludes
/// the transient `derived/log`. A migration commit retracts the old
/// definition and asserts the new one: the rule fires in that commit,
/// against the new definition only.
async fn a_rule_reading_a_definition_fires_in_the_migration_commit_against_the_new_form<
    S: PeerSpace,
>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let x: Entity = "app:x".parse()?;
    let old = statement("app/def", &x, Value::String("old".into()));
    let new = statement("app/def", &x, Value::String("new".into()));
    branch
        .transaction()
        .assert(old.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;

    let log: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "log": { "the": "derived/log", "as": "text:" } }
    }))?;
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "log": { "the": "derived/log", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "def": { "the": "app/def", "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "def": { "?": { "name": "log" } }
            }
        }]
    }))?;
    branch
        .transaction()
        .assert(Transient(log.this()))
        .assert(rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;

    let batch = branch
        .transaction()
        .retract(old)
        .assert(new)
        .commit()
        .perform(session)
        .await?;
    let concluded: Vec<(String, Entity, Value)> = batch
        .induced()
        .clone()
        .into_instructions()
        .into_iter()
        .filter_map(|instruction| match instruction {
            Instruction::Assert(fact, _) => Some((fact.the.to_string(), fact.of, fact.is)),
            Instruction::Retract(_) => None,
        })
        .collect();
    assert_eq!(
        concluded,
        vec![("derived/log".to_string(), x, Value::String("new".into()))],
        "the rule fires in the migration commit, against the new form only"
    );
    Ok(())
}

/// A session on a fresh peer kept on the filesystem under `root`.
#[cfg(not(target_arch = "wasm32"))]
async fn on_disk(
    root: &std::path::Path,
) -> Result<(
    Peer<dialog_storage::provider::storage::NativeSpace, Session>,
    Peer<dialog_storage::provider::storage::NativeSpace>,
)> {
    crate::helpers::filesystem_session_with_peer(root).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn an_old_form_written_unseen_survives_the_upgrade_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    an_old_form_written_unseen_survives_the_upgrade(&session, &peer).await
}

/// On the filesystem provider. Native only: in the browser a branch is
/// kept in IndexedDB and OPFS, and the web run of
/// `an_old_form_written_unseen_survives_the_upgrade_on_a_volatile_branch`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn an_old_form_written_unseen_survives_the_upgrade_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = on_disk(root.path()).await?;
    an_old_form_written_unseen_survives_the_upgrade(&session, &peer).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn an_old_form_a_stale_replica_writes_again_is_inert_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    an_old_form_a_stale_replica_writes_again_is_inert_until_the_next_upgrade(&session, &peer).await
}

/// On the filesystem provider. Native only: the web run of
/// `an_old_form_a_stale_replica_writes_again_is_inert_on_a_volatile_branch`
/// pins the same in the browser.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn an_old_form_a_stale_replica_writes_again_is_inert_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = on_disk(root.path()).await?;
    an_old_form_a_stale_replica_writes_again_is_inert_until_the_next_upgrade(&session, &peer).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn a_rule_reading_a_definition_fires_in_the_migration_commit_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    a_rule_reading_a_definition_fires_in_the_migration_commit_against_the_new_form(&session, &peer)
        .await
}

/// On the filesystem provider. Native only: the web run of
/// `a_rule_reading_a_definition_fires_in_the_migration_commit_on_a_volatile_branch`
/// pins the same in the browser.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_rule_reading_a_definition_fires_in_the_migration_commit_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = on_disk(root.path()).await?;
    a_rule_reading_a_definition_fires_in_the_migration_commit_against_the_new_form(&session, &peer)
        .await
}
