//! What a commit leaves under the entities it retracts rule bodies from,
//! once every write is in, in the shapes the eighth review of the
//! withdrawal probed: two entities settled by firings in one commit, a
//! rule retracted while its `control:` reader is installed, a last body
//! this release cannot read, an index no body writes, and a rule beside
//! the body of another rule that is withdrawn.

use super::*;

fn statement(the: &str, of: &Entity, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: relation(the)?,
        of: of.clone(),
        is,
        cause: None,
        cardinality: Some(Cardinality::Many),
    })
}

/// `facts`, in the order [`rule_facts`] answers.
fn sorted(mut facts: Vec<(String, Value)>) -> Vec<(String, Value)> {
    facts.sort_by_key(|fact| format!("{fact:?}"));
    facts
}

/// The index facts installing `rule` writes.
async fn indexes_of<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &Alike,
) -> Result<Vec<(String, Value)>> {
    let source = source_attr().as_str().to_string();
    Ok(rule
        .installed(repo, session)
        .await?
        .into_iter()
        .filter(|(the, _)| *the != source)
        .collect())
}

/// The entity this release gives [`alike`] holds `main`'s body of it and
/// of the rule reading `c` in `control:`, with the indexes they share,
/// and the `control:` reader is installed under its own identity too.
/// One commit names both of this release's bodies on commands a
/// `retract!` rule fires on: `alike`'s `main` body under the entity, the
/// `control:` reader's under its identity. Nothing of either rule is
/// left under either entity, neither derives anything, and
/// `upgrade_rules` finds nothing.
async fn two_entities_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
) -> Result<()> {
    let rule = Alike::new(inductive)?;
    let control = Alike::reading(inductive, Some("control:"))?;
    let entity = rule.this();
    let source = source_attr().as_str().to_string();
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut facts = indexes_of(&repo, session, &rule).await?;
    facts.push((source.clone(), Value::Bytes(rule.before())));
    facts.push((source.clone(), Value::Bytes(rule.before_in_control())));
    landed(&branch, session, &entity, facts).await?;
    control.write(&branch, session, false).await?;
    branch
        .transaction()
        .assert(&retracting_bodies(false)?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;

    let (first, second): (Entity, Entity) = ("cmd:first".parse()?, "cmd:second".parse()?);
    branch
        .transaction()
        .assert(statement(
            "kill/target",
            &first,
            Value::Entity(entity.clone()),
        )?)
        .assert(statement(
            "kill/bytes",
            &first,
            Value::Bytes(rule.before()),
        )?)
        .assert(statement(
            "kill/target",
            &second,
            Value::Entity(control.this()),
        )?)
        .assert(statement(
            "kill/bytes",
            &second,
            Value::Bytes(control.encode()),
        )?)
        .commit()
        .publish()
        .perform(session)
        .await?;

    let branch = repo.branch("main").load().perform(session).await?;
    let none: Vec<(String, Value)> = Vec::new();
    assert_eq!(
        rule_facts(&branch, session, &entity).await?,
        none,
        "nothing of either rule is left under the entity alike's body was retracted from"
    );
    assert_eq!(
        rule_facts(&branch, session, &control.this()).await?,
        none,
        "nothing of the control: reader is left under its identity"
    );
    assert!(
        !rule.fires(&repo, &branch, session).await?,
        "the retracted rule derives nothing"
    );
    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.revision, None,
        "the upgrade finds nothing: {upgraded:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_withdraws_two_rules_firings_retract_under_two_entities_in_one_commit_on_a_volatile_branch()
-> Result<()> {
    for inductive in [false, true] {
        let (session, peer) = test_session_with_peer().await;
        two_entities_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_withdraws_two_rules_firings_retract_under_two_entities_in_one_commit_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_withdraws_two_rules_firings_retract_under_two_entities_in_one_commit_on_a_filesystem_branch()
-> Result<()> {
    for inductive in [false, true] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        two_entities_scenario(&session, &peer, inductive).await?;
    }
    Ok(())
}

/// The entity this release gives [`alike`] holds `main`'s body of it and
/// of the rule reading `c` in `control:`, with the indexes they share.
/// One commit, on the branch or, when `stacked`, through a stack,
/// retracts `alike` and installs the `control:` reader. `alike`'s body
/// goes; the `control:` reader's `main` body stays under the entity with
/// the indexes it writes, and the reader is installed under its
/// identity. `alike` derives nothing. `upgrade_rules` moves the body
/// left under the entity to the reader's identity, which already holds
/// exactly its install, and leaves nothing under the entity; a second
/// upgrade finds nothing.
async fn retracted_beside_an_installed_reader_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
    stacked: bool,
) -> Result<()> {
    let rule = Alike::new(inductive)?;
    let control = Alike::reading(inductive, Some("control:"))?;
    let entity = rule.this();
    let source = source_attr().as_str().to_string();
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let indexes = indexes_of(&repo, session, &rule).await?;
    assert_eq!(
        indexes,
        indexes_of(&repo, session, &control).await?,
        "the two rules write one set of indexes"
    );
    let mut facts = indexes.clone();
    facts.push((source.clone(), Value::Bytes(rule.before())));
    facts.push((source.clone(), Value::Bytes(rule.before_in_control())));
    landed(&branch, session, &entity, facts).await?;

    macro_rules! commit {
        ($transaction:expr) => {{
            let transaction = match (&rule, &control) {
                (Alike::Deductive(rule), Alike::Deductive(control)) => {
                    $transaction.retract(rule).assert(control)
                }
                (Alike::Inductive(rule), Alike::Inductive(control)) => {
                    $transaction.retract(rule).assert(control)
                }
                _ => unreachable!("one kind"),
            };
            transaction.commit().publish().perform(session).await?;
        }};
    }
    if stacked {
        let stack = branch.stack().perform(session).await?;
        commit!(stack.transaction());
    } else {
        commit!(branch.transaction());
    }

    let case = format!("inductive {inductive}, stacked {stacked}");
    let branch = repo.branch("main").load().perform(session).await?;
    let mut left = indexes.clone();
    left.push((source.clone(), Value::Bytes(rule.before_in_control())));
    assert_eq!(
        rule_facts(&branch, session, &entity).await?,
        sorted(left),
        "{case}: the control: reader's body and the indexes it writes stay"
    );
    let reader = control.installed(&repo, session).await?;
    assert_eq!(
        rule_facts(&branch, session, &control.this()).await?,
        reader,
        "{case}: the control: reader is installed under its identity"
    );
    assert!(
        !rule.fires(&repo, &branch, session).await?,
        "{case}: the retracted rule derives nothing"
    );

    branch.upgrade_rules().perform(session).await?;
    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &entity).await?,
        Vec::<(String, Value)>::new(),
        "{case}: the upgrade leaves nothing under the entity"
    );
    assert_eq!(
        rule_facts(&branch, session, &control.this()).await?,
        reader,
        "{case}: and exactly the reader's install under its identity"
    );
    let again = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        again.revision, None,
        "{case}: a second upgrade finds nothing: {again:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_body_of_a_reader_installed_in_the_commit_retracting_the_rule_beside_it_on_a_volatile_branch()
-> Result<()> {
    for inductive in [false, true] {
        for stacked in [false, true] {
            let (session, peer) = test_session_with_peer().await;
            retracted_beside_an_installed_reader_scenario(&session, &peer, inductive, stacked)
                .await?;
        }
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_the_body_of_a_reader_installed_in_the_commit_retracting_the_rule_beside_it_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_body_of_a_reader_installed_in_the_commit_retracting_the_rule_beside_it_on_a_filesystem_branch()
-> Result<()> {
    for inductive in [false, true] {
        for stacked in [false, true] {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            retracted_beside_an_installed_reader_scenario(&session, &peer, inductive, stacked)
                .await?;
        }
    }
    Ok(())
}

/// What the commit in [`opaque_scenario`] retracts.
#[derive(Debug, Clone, Copy)]
enum Opaque {
    /// The entity holds bytes that are no rule as its only body, and the
    /// commit retracts them.
    OnlyBody,
    /// The entity holds them beside `main`'s body of [`alike`], and the
    /// commit retracts [`alike`].
    LeftLast,
    /// The entity holds them beside `main`'s body of [`alike`] and an
    /// index fact no body writes, and the commit retracts the bytes.
    RetractedBesideAStaleIndex,
}

/// Bytes stored as a body that read as no rule.
const JUNK: [u8; 3] = [1, 2, 3];

/// The entity this release gives [`alike`] holds its indexes and bytes
/// that are no rule as a body, with what `case` says, and one commit
/// retracts what `case` says.
///
/// Retracting the only body leaves nothing. Retracting [`alike`] leaves
/// the bytes, the last body, and withdraws the indexes the retraction
/// names, which are all there are; the rule derives nothing. Retracting
/// the bytes beside [`alike`]'s body leaves the body and the indexes it
/// writes, and withdraws the index no body writes; the rule fires.
async fn opaque_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    inductive: bool,
    case: Opaque,
) -> Result<()> {
    let rule = Alike::new(inductive)?;
    let entity = rule.this();
    let source = source_attr().as_str().to_string();
    let junk = (source.clone(), Value::Bytes(JUNK.to_vec()));
    let body = (source.clone(), Value::Bytes(rule.before()));
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let indexes = indexes_of(&repo, session, &rule).await?;
    let stale = (
        "dialog.rule/reads".to_string(),
        Value::Entity("on:p/stale".parse()?),
    );
    assert!(!indexes.contains(&stale), "no body writes the stale index");
    let mut facts = indexes.clone();
    facts.push(junk.clone());
    if !matches!(case, Opaque::OnlyBody) {
        facts.push(body.clone());
    }
    if matches!(case, Opaque::RetractedBesideAStaleIndex) {
        facts.push(stale);
    }
    landed(&branch, session, &entity, facts).await?;

    let transaction = branch.transaction();
    let transaction = match (case, &rule) {
        (Opaque::LeftLast, Alike::Deductive(rule)) => transaction.retract(rule),
        (Opaque::LeftLast, Alike::Inductive(rule)) => transaction.retract(rule),
        _ => transaction.retract(statement(&source, &entity, junk.1.clone())?),
    };
    transaction.commit().publish().perform(session).await?;

    let branch = repo.branch("main").load().perform(session).await?;
    let (left, fires) = match case {
        Opaque::OnlyBody => (Vec::new(), false),
        Opaque::LeftLast => (vec![junk], false),
        Opaque::RetractedBesideAStaleIndex => {
            let mut left = indexes;
            left.push(body);
            (left, true)
        }
    };
    assert_eq!(
        rule_facts(&branch, session, &entity).await?,
        sorted(left),
        "{case:?}, inductive {inductive}: what is left under the entity"
    );
    assert_eq!(
        rule.fires(&repo, &branch, session).await?,
        fires,
        "{case:?}, inductive {inductive}: whether the rule fires"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_settles_an_entity_whose_last_body_this_release_cannot_read_on_a_volatile_branch()
-> Result<()> {
    for inductive in [false, true] {
        for case in [
            Opaque::OnlyBody,
            Opaque::LeftLast,
            Opaque::RetractedBesideAStaleIndex,
        ] {
            let (session, peer) = test_session_with_peer().await;
            opaque_scenario(&session, &peer, inductive, case).await?;
        }
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_settles_an_entity_whose_last_body_this_release_cannot_read_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_settles_an_entity_whose_last_body_this_release_cannot_read_on_a_filesystem_branch()
-> Result<()> {
    for inductive in [false, true] {
        for case in [
            Opaque::OnlyBody,
            Opaque::LeftLast,
            Opaque::RetractedBesideAStaleIndex,
        ] {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            opaque_scenario(&session, &peer, inductive, case).await?;
        }
    }
    Ok(())
}

/// A rule is installed under its identity, which also holds the body of
/// the rule reading `p/c` in `control:` with the indexes that rule
/// writes, as a release that gave the reader that entity stored it.
/// Retracting the reader, on the branch or, when `stacked`, through a
/// stack, withdraws its body there: the rule keeps exactly what
/// installing it writes and fires, and `upgrade_rules` finds nothing.
async fn beside_a_moved_body_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    stacked: bool,
) -> Result<()> {
    let any = rule()?;
    let control = rule_reading(Some("control:"))?;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    stored_under(&repo, &branch, session, &control, &any.this()).await?;
    branch
        .transaction()
        .assert(&any)
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    if stacked {
        let stack = branch.stack().perform(session).await?;
        stack
            .transaction()
            .retract(&control)
            .commit()
            .publish()
            .perform(session)
            .await?;
    } else {
        branch
            .transaction()
            .retract(&control)
            .commit()
            .publish()
            .perform(session)
            .await?;
    }

    let branch = repo.branch("main").load().perform(session).await?;
    assert_eq!(
        rule_facts(&branch, session, &any.this()).await?,
        installed(&repo, session, &any).await?,
        "stacked {stacked}: the rule keeps exactly what installing it writes"
    );
    let (this, x) = seed(&branch, session).await?;
    assert!(
        derived(&repo, session, &any)
            .await?
            .contains(&(this, Value::Entity(x))),
        "stacked {stacked}: the rule fires"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    let upgraded = branch.upgrade_rules().perform(session).await?;
    assert_eq!(
        upgraded.revision, None,
        "stacked {stacked}: the upgrade finds nothing: {upgraded:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_rule_installed_where_another_rules_moved_body_is_withdrawn_on_a_volatile_branch()
-> Result<()> {
    for stacked in [false, true] {
        let (session, peer) = test_session_with_peer().await;
        beside_a_moved_body_scenario(&session, &peer, stacked).await?;
    }
    Ok(())
}

/// Native only: the filesystem provider is the native one. The web run
/// of `it_keeps_a_rule_installed_where_another_rules_moved_body_is_withdrawn_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_rule_installed_where_another_rules_moved_body_is_withdrawn_on_a_filesystem_branch()
-> Result<()> {
    for stacked in [false, true] {
        let root = tempfile::tempdir()?;
        let (session, peer) = filesystem_session_with_peer(root.path()).await?;
        beside_a_moved_body_scenario(&session, &peer, stacked).await?;
    }
    Ok(())
}
