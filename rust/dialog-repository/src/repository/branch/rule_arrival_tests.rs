//! A rule that arrives where it is held already is no new rule, and one that
//! is new fires over what holds, whatever it replaces.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{
    Cardinality, Changes, Entity, Fact, Instruction, Selector, Statement as _, Update as _, Value,
    selector::Constrained,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::canonical::Label;
use dialog_query::{DeductiveRule, InductiveRule};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, Download};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn read(the: &str, kind: &str, field: &str, is: &str) -> Json {
    json!({
        "assert": { "with": { field: { "the": the, "as": kind } } },
        "where": { "this": var("this"), field: var(is) }
    })
}

/// Labels whoever has a name with it.
fn labels() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": "out/label", "as": "text:" } } },
        "when": [read("user/name", "text:", "name", "label")]
    }))?)
}

/// Withdraws the nick of whoever has a name.
fn forgets() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "retract!": { "with": { "nick": { "the": "user/nick", "as": "text:" } } },
        "when": [
            read("user/name", "text:", "name", "name"),
            read("user/nick", "text:", "nick", "nick")
        ]
    }))?)
}

/// `facts`, as another replica wrote them: no rule fires for them until a
/// commit here.
async fn arrived<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    facts: &[(&str, &str, Value)],
) -> Result<()> {
    let changes = facts
        .iter()
        .map(|(the, of, is)| {
            Ok(Instruction::Assert(
                Fact {
                    the: the.parse()?,
                    of: of.parse()?,
                    is: is.clone(),
                },
                Cardinality::One,
            ))
        })
        .collect::<Result<Changes>>()?;
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Writes one fact no rule reads, as any commit here would.
async fn commits<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    note: &str,
) -> Result<()> {
    branch
        .transaction()
        .assert(
            dialog_query::the!("plain/note")
                .of("id:note".parse::<Entity>()?)
                .is(note.to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    Ok(())
}

async fn values<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &str,
) -> Result<Vec<Value>> {
    let selector: Selector<Constrained> = Selector::new().of(of.parse()?).the(the.parse()?);
    let facts: Vec<Fact> = branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

fn text(is: &str) -> Value {
    Value::String(is.into())
}

/// A replica of its own, `other`, that pulls `main` and then writes, so
/// its rules run over what it pulled.
async fn pulls<S: PeerSpace>(
    session: &Peer<S, Session>,
    main: &Branch,
    other: &Branch,
    note: &str,
) -> Result<()> {
    other
        .pull(Download::MinimalRanges)
        .from(main)
        .perform(session)
        .await?;
    other.refresh(session).await?;
    commits(other, session, note).await
}

/// Two replicas that each install one rule and then sync fire it for
/// nothing either held: the rule arrives where it is held already.
async fn installed_twice_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let facts = [
        ("user/name", "id:ann", text("Ann")),
        ("user/nick", "id:ann", text("annie")),
    ];
    arrived(&main, session, &facts).await?;
    let other = repo.branch("other").open().perform(session).await?;
    pulls(session, &main, &other, "held by both").await?;
    // Fires on a name alone, so a nick written later stands.
    let rule = forgets()?.labeled(Label {
        trigger: Some("user/name".into()),
    })?;
    for branch in [&main, &other] {
        branch
            .transaction()
            .assert(rule.clone())
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch.refresh(session).await?;
        assert_eq!(
            values(branch, session, "user/nick", "id:ann").await?,
            vec![],
            "installed here, it fires over what holds"
        );
    }
    other
        .transaction()
        .assert(
            dialog_query::the!("user/nick")
                .of("id:ann".parse::<Entity>()?)
                .is("back".to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    other.refresh(session).await?;
    pulls(session, &main, &other, "synced").await?;
    assert_eq!(
        values(&other, session, "user/nick", "id:ann").await?,
        vec![text("back")],
        "the nick put back stands"
    );
    Ok(())
}

/// A rule revoked here and then received again is new again: it fires over
/// what holds, as one never held does.
async fn revoked_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let rule = forgets()?.labeled(Label {
        trigger: Some("user/name".into()),
    })?;
    arrived(&main, session, &[("user/name", "id:ann", text("Ann"))]).await?;
    main.transaction()
        .assert(rule.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    main.refresh(session).await?;
    let other = repo.branch("other").open().perform(session).await?;
    pulls(session, &main, &other, "held by both").await?;
    other
        .transaction()
        .retract(rule.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    other.refresh(session).await?;
    arrived(&other, session, &[("user/nick", "id:ann", text("back"))]).await?;
    commits(&other, session, "without the rule").await?;
    assert_eq!(
        values(&other, session, "user/nick", "id:ann").await?,
        vec![text("back")],
        "revoked, it does not fire"
    );
    let mut again = Changes::new();
    rule.assert(&mut again);
    arrive(&other, session, again).await?;
    other.refresh(session).await?;
    commits(&other, session, "received again").await?;
    assert_eq!(
        values(&other, session, "user/nick", "id:ann").await?,
        vec![],
        "received again, it fires over what holds"
    );
    Ok(())
}

/// An edited rule is another rule: it is new to a peer that held the rule it
/// replaces, and fires over what the peer holds.
async fn edited_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    // Each ends where the label it writes is there.
    let unless = json!([read("out/label", "text:", "label", "label")]);
    let mut rule = serde_json::to_value(labels()?)?;
    rule["unless"] = unless.clone();
    let rule: InductiveRule = serde_json::from_value(rule)?;
    let edited: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": "out/label", "as": "text:" } } },
        "when": [read("user/title", "text:", "title", "label")],
        "unless": unless
    }))?;
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let facts = [
        ("user/name", "id:ann", text("Ann")),
        ("user/title", "id:ann", text("Dr")),
    ];
    arrived(&main, session, &facts).await?;
    installs(&main, session, rule.clone()).await?;
    let other = repo.branch("other").open().perform(session).await?;
    pulls(session, &main, &other, "held by both").await?;
    let edits = main.transaction().retract(rule).assert(edited);
    edits.commit().publish().perform(session).await?;
    main.refresh(session).await?;
    writes(&other, session, "out/label", "id:ann", "Edited").await?;
    pulls(session, &main, &other, "pulled the edit").await?;
    assert_eq!(
        values(&other, session, "out/label", "id:ann").await?,
        vec![text("Dr")],
        "an edited rule is a new one"
    );
    Ok(())
}

/// Two replicas that each install one rule that derives, where one that fires
/// on what it derives is held, and then sync: what a person wrote over that
/// one's value stands on both, as nothing new is derived for the rule arriving
/// again.
async fn derives_twice_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let derives: DeductiveRule = serde_json::from_value(json!({
        "deduce": { "with": { "alias": { "the": "user/alias", "as": "text:" } } },
        "when": [read("user/name", "text:", "name", "alias")]
    }))?;
    let fires: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "label": { "the": "out/label", "as": "text:" } } },
        "when": [read("user/alias", "text:", "alias", "label")]
    }))?;
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    installs(&main, session, fires).await?;
    writes(&main, session, "user/name", "id:ann", "Ann").await?;
    let other = repo.branch("other").open().perform(session).await?;
    pulls(session, &main, &other, "held by both").await?;
    for branch in [&main, &other] {
        installs(branch, session, derives.clone()).await?;
        assert_eq!(
            values(branch, session, "out/label", "id:ann").await?,
            vec![text("Ann")],
            "installed here, what it derives fires the other"
        );
        writes(branch, session, "out/label", "id:ann", "Edited").await?;
    }
    for (from, to) in [(&main, &other), (&other, &main)] {
        pulls(session, from, to, "synced").await?;
        assert_eq!(
            values(to, session, "out/label", "id:ann").await?,
            vec![text("Edited")],
            "what a person wrote stands"
        );
    }
    // A rule over what is derived is evaluated in full where that changes, so
    // it writes Ann's label again from here on.
    for to in [&other, &main] {
        writes(to, session, "user/name", "id:bob", "Bob").await?;
        assert_eq!(
            values(to, session, "out/label", "id:bob").await?,
            vec![text("Bob")],
            "both rules run"
        );
    }
    Ok(())
}

async fn installs<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: impl dialog_corpus::Statement,
) -> Result<()> {
    let installs = branch.transaction().assert(rule);
    installs.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// Writes `is` here, as a person would.
async fn writes<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &str,
    is: &str,
) -> Result<()> {
    let mut changes = Changes::new();
    changes.associate(the.parse()?, of.parse()?, text(is), Cardinality::One);
    installs(branch, session, changes).await
}

#[dialog_common::test]
async fn it_fires_no_rule_two_replicas_each_installed_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(installed_twice_scenario(&session, &peer)).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_two_replicas_each_installed_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_two_replicas_each_installed_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    Box::pin(installed_twice_scenario(&session, &peer)).await
}

#[dialog_common::test]
async fn it_fires_a_rule_revoked_and_received_again_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(revoked_scenario(&session, &peer)).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_a_rule_revoked_and_received_again_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_a_rule_revoked_and_received_again_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    Box::pin(revoked_scenario(&session, &peer)).await
}

#[dialog_common::test]
async fn it_fires_an_edited_rule_on_a_peer_that_held_the_one_before_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(edited_scenario(&session, &peer)).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_an_edited_rule_on_a_peer_that_held_the_one_before_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_an_edited_rule_on_a_peer_that_held_the_one_before_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    Box::pin(edited_scenario(&session, &peer)).await
}

#[dialog_common::test]
async fn it_fires_no_rule_on_what_two_replicas_each_derive_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    Box::pin(derives_twice_scenario(&session, &peer)).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_fires_no_rule_on_what_two_replicas_each_derive_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_fires_no_rule_on_what_two_replicas_each_derive_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    Box::pin(derives_twice_scenario(&session, &peer)).await
}
