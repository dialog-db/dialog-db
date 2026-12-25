//! A rule whose premise binds one of its concept's optional fields to a
//! variable is stored as the rule it is: installed here, and upgraded
//! from the bodies 0.5.0 and the builds since #893 stored. Run on the
//! volatile and the filesystem providers.
//!
//! The stored rules are those 0.5.0 installed
//! (`transaction/fixtures/v0.5.0-optional.json`) and those `main` at
//! 853c04c installed (`transaction/fixtures/main-853c04c-optional.json`),
//! landed as a replica that ran either holds them.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Fact, Relation as CorpusRelation, Selector, Statement as _};
use dialog_corpus::{Value, selector::Constrained};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptConclusion, ConceptQuery, DeductiveRule, InductiveRule,
    Parameters, Relation, Term, the,
};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use super::second_body_tests::errors;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::source_attr;
use crate::{Branch, Repository};

/// The build that stored a fixture.
#[derive(Clone, Copy)]
enum Build {
    /// 0.5.0, which named the variable.
    Release,
    /// `main` at 853c04c, after #893, which blanked it.
    Since893,
    /// 0.5.0, the rules whose author left the field blank.
    ReleaseBlank,
}

fn fixture(build: Build) -> Json {
    let text = match build {
        Build::Release => include_str!("transaction/fixtures/v0.5.0-optional.json"),
        Build::ReleaseBlank => include_str!("transaction/fixtures/v0.5.0-optional-blank.json"),
        Build::Since893 => include_str!("transaction/fixtures/main-853c04c-optional.json"),
    };
    serde_json::from_str(text).expect("the fixture parses")
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
        .collect()
}

fn value(json: &Json) -> Value {
    if let Some(bytes) = json.get("bytes").and_then(Json::as_str) {
        return Value::Bytes(unhex(bytes));
    }
    if let Some(entity) = json.get("entity").and_then(Json::as_str) {
        return Value::Entity(entity.parse().expect("an entity"));
    }
    if let Some(symbol) = json.get("symbol").and_then(Json::as_str) {
        return Value::Symbol(symbol.parse().expect("a symbol"));
    }
    panic!("not a captured value: {json}")
}

/// The facts `build` wrote to install the rule named `name`.
fn installed_by(build: Build, name: &str) -> Vec<AttributeStatement> {
    fixture(build)["rules"][name]["facts"]
        .as_array()
        .expect("captured facts")
        .iter()
        .map(|fact| AttributeStatement {
            the: Relation::from(
                fact["the"]
                    .as_str()
                    .expect("an attribute")
                    .parse::<CorpusRelation>()
                    .expect("an attribute"),
            ),
            of: fact["of"]
                .as_str()
                .expect("an entity")
                .parse()
                .expect("an entity"),
            is: value(&fact["is"]),
            cardinality: Some(Cardinality::Many),
        })
        .collect()
}

/// The entity `build` stored the rule named `name` under.
fn stored_by(build: Build, name: &str) -> Entity {
    fixture(build)["rules"][name]["entity"]
        .as_str()
        .expect("captured")
        .parse()
        .expect("an entity")
}

/// An account: a required `name` and an optional `retired-at`.
fn account() -> Json {
    json!({ "with": {
        "name": { "the": "account/name", "as": "text:" },
        "retired-at": { "the": "account/retired-at", "as": "text:", "optional": true }
    } })
}

/// `account.view/name` of every account, its `retired-at` bound to a
/// variable nothing else reads.
fn bound_once() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "name": { "the": "account.view/name", "as": "text:" } } },
        "when": [{
            "assert": account(),
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } },
                "retired-at": { "?": { "name": "retired" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `account.view/name` and the optional `account.view/retired-at` of
/// every account, its `retired-at` read again by the head.
fn bound_again() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "name": { "the": "account.view/name", "as": "text:" },
            "at": { "the": "account.view/retired-at", "as": "text:", "optional": true }
        } },
        "when": [{
            "assert": account(),
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } },
                "retired-at": { "?": { "name": "at" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `assert!` `account.copy/name` of every account, its `retired-at`
/// bound to a variable nothing else reads.
fn bound_once_induced() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "name": { "the": "account.copy/name", "as": "text:" } } },
        "when": [{
            "assert": account(),
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } },
                "retired-at": { "?": { "name": "retired" } }
            }
        }]
    }))?)
}

/// `account.view/name` of every account, its `retired-at` not bound.
fn left_out() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "name": { "the": "account.view/name", "as": "text:" } } },
        "when": [{
            "assert": account(),
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `assert!` `account.copy/name` of every account, its `retired-at` not
/// bound.
fn left_out_induced() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "name": { "the": "account.copy/name", "as": "text:" } } },
        "when": [{
            "assert": account(),
            "where": {
                "this": { "?": { "name": "this" } },
                "name": { "?": { "name": "name" } }
            }
        }]
    }))?)
}

/// Alice, retired, and bob, not.
async fn seed<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<()> {
    let alice: Entity = "id:alice".parse()?;
    let bob: Entity = "id:bob".parse()?;
    branch
        .transaction()
        .assert(
            the!("account/name")
                .of(alice.clone())
                .is("alice".to_string()),
        )
        .assert(the!("account/retired-at").of(alice).is("2026".to_string()))
        .assert(the!("account/name").of(bob).is("bob".to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// The one body the branch `main`, loaded afresh, stores for `rule`.
async fn stored_body<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<u8>> {
    let branch = repo.branch("main").load().perform(session).await?;
    let selector: Selector<Constrained> = Selector::new().of(rule.clone()).the(source_attr());
    let sources: Vec<Fact> = branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    let [source] = sources.as_slice() else {
        anyhow::bail!("one body is stored for {rule}, found {}", sources.len());
    };
    let Value::Bytes(bytes) = &source.is else {
        anyhow::bail!("the body is bytes");
    };
    Ok(bytes.clone())
}

/// The names `account.view/name` holds on `main`, loaded afresh.
async fn viewed<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
) -> Result<Vec<Value>> {
    let branch = repo.branch("main").load().perform(session).await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("name".into(), Term::var("name"));
    let rows: Vec<ConceptConclusion> = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "name": { "the": "account.view/name", "as": "text:" }
            } }))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut names: Vec<Value> = rows
        .iter()
        .filter_map(|row| row.source().value_of("name").cloned())
        .collect();
    names.sort_by_key(|name| format!("{name:?}"));
    Ok(names)
}

fn text(name: &str) -> Value {
    Value::String(name.to_string())
}

/// A rule binding an optional field to a variable used once is accepted
/// by a transaction, stored as it encodes, and derives for every
/// account, the one with the field and the one without.
async fn installed_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = bound_once()?;
    let identity = rule.this();
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    seed(&branch, session).await?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let body = stored_body(&repo, session, &identity).await?;
    assert_eq!(body, rule.encode(), "the body is the rule's encoding");
    assert!(
        DeductiveRule::decode(&body)
            .map_err(anyhow::Error::msg)?
            .stored_as(&identity),
        "the body reads back as the rule under its identity"
    );
    assert_eq!(
        viewed(&repo, session).await?,
        vec![text("alice"), text("bob")],
        "the rule derives for every account"
    );
    Ok(())
}

/// The bodies 0.5.0 stored for rules binding an optional field, landed
/// as a replica on that release holds them, are upgraded: each is stored
/// under the identity this release gives the rule, with the body this
/// release writes for it, and the deductive one derives for every
/// account. A second upgrade finds nothing.
async fn upgraded_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    seed(&branch, session).await?;
    let mut changes = Changes::new();
    for name in [
        "optional_bound_once",
        "optional_bound_again",
        "optional_bound_once_induced",
    ] {
        for fact in installed_by(Build::Release, name) {
            fact.assert(&mut changes);
        }
    }
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;

    let upgraded = branch.upgrade_rules().perform(session).await?;
    let expected = [
        (
            "optional_bound_once",
            bound_once()?.this(),
            bound_once()?.encode(),
        ),
        (
            "optional_bound_again",
            bound_again()?.this(),
            bound_again()?.encode(),
        ),
        (
            "optional_bound_once_induced",
            bound_once_induced()?.this(),
            bound_once_induced()?.encode(),
        ),
    ];
    for (name, identity, encoding) in expected {
        let release = stored_by(Build::Release, name);
        if release == identity {
            assert!(
                upgraded.rewritten.contains(&identity),
                "{name}: under its identity since 0.5.0, its body rewritten: {upgraded:?}"
            );
        } else {
            assert!(
                upgraded.reinstalled.contains(&(release, identity.clone())),
                "{name}: reinstalled under its identity: {upgraded:?}"
            );
        }
        assert_eq!(
            stored_body(&repo, session, &identity).await?,
            encoding,
            "{name}: the body this release writes for the rule"
        );
    }
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    assert!(upgraded.unmapped.is_empty(), "{upgraded:?}");
    assert_eq!(
        viewed(&repo, session).await?,
        vec![text("alice"), text("bob")],
        "the upgraded rule derives for every account"
    );

    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.upgrade_rules().perform(session).await?;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

/// A rule 0.5.0 stored, under the entity 0.5.0's own hash gave it, is the
/// same beside another body as alone: before the upgrade it answers what
/// it answers alone and is reported for the same reason, and after it the
/// rule derives for every account.
async fn beside_another_body_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let name = "optional_bound_once";
    let release = stored_by(Build::Release, name);
    let mut before: Option<(Vec<Value>, Vec<String>)> = None;
    // The body 0.5.0 stored is read between the two others.
    for other in [None, Some(vec![1, 2, 3]), Some(vec![0xff; 3])] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        seed(&branch, session).await?;
        let mut changes = Changes::new();
        for fact in installed_by(Build::Release, name) {
            fact.assert(&mut changes);
        }
        if let Some(other) = &other {
            AttributeStatement {
                the: Relation::from(source_attr()),
                of: release.clone(),
                is: Value::Bytes(other.clone()),
                cardinality: Some(Cardinality::Many),
            }
            .assert(&mut changes);
        }
        arrive(&branch, session, changes).await?;
        branch.refresh(session).await?;

        let answered = viewed(&repo, session).await?;
        let told = errors(&branch, session, &release).await?;
        match &before {
            None => before = Some((answered, told)),
            Some((alone, reasons)) => {
                assert_eq!(&answered, alone, "{other:?}: before the upgrade");
                for reason in reasons {
                    assert!(told.contains(reason), "{other:?}: {told:?}");
                }
                assert_eq!(told.len(), reasons.len() + 1, "{other:?}: {told:?}");
            }
        }

        let upgraded = branch.upgrade_rules().perform(session).await?;
        assert_eq!(
            upgraded.undecodable.len(),
            usize::from(other.is_some()),
            "{upgraded:?}"
        );
        assert_eq!(
            viewed(&repo, session).await?,
            vec![text("alice"), text("bob")],
            "{other:?}: the upgraded rule derives for every account"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_rule_0_5_stored_beside_another_body() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    beside_another_body_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_keeps_a_rule_0_5_stored_beside_another_body` pins the same scenario
/// on the browser's storage.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_rule_0_5_stored_beside_another_body_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    beside_another_body_scenario(&session, &peer).await
}

/// The bodies a build between #893 and #921 stored for rules binding an
/// optional field once, which blank the variable, landed as a replica on
/// that build holds them. Such a body is no rule here until it is
/// upgraded: it decodes to the rule without the field, which is not the
/// rule stored under its entity, so nothing derives through it. The
/// upgrade reinstalls it as that rule, under that rule's identity, and it
/// derives for every account. A variable used once on an optional field
/// is the field left out, so that is the rule as written.
async fn since_893_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    seed(&branch, session).await?;
    let mut changes = Changes::new();
    let mut bodies = Vec::new();
    for (name, written) in [
        ("optional_bound_once", bound_once()?.this()),
        ("optional_bound_once_induced", bound_once_induced()?.this()),
    ] {
        for fact in installed_by(Build::Since893, name) {
            if fact.the.to_string() == "dialog.rule/source"
                && let Value::Bytes(body) = &fact.is
            {
                bodies.push((
                    name,
                    stored_by(Build::Since893, name),
                    body.clone(),
                    written.clone(),
                ));
            }
            fact.assert(&mut changes);
        }
    }
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    assert_eq!(
        viewed(&repo, session).await?,
        Vec::<Value>::new(),
        "before the upgrade the body is no rule here, and derives nothing"
    );

    let upgraded = branch.upgrade_rules().perform(session).await?;
    for (name, stored, body, written) in bodies {
        let read = match name {
            "optional_bound_once" => DeductiveRule::decode(&body).map(|rule| rule.this()),
            _ => InductiveRule::decode(&body).map(|rule| rule.this()),
        }
        .map_err(anyhow::Error::msg)?;
        assert_ne!(
            read, stored,
            "{name}: the body is not the rule stored under its entity"
        );
        assert_eq!(
            read, written,
            "{name}: the rule as written, which leaves the field out"
        );
        assert!(
            upgraded.reinstalled.contains(&(stored, read.clone())),
            "{name}: reinstalled as the rule its body decodes to: {upgraded:?}"
        );
        let reinstalled = stored_body(&repo, session, &read).await?;
        let stored_as = match name {
            "optional_bound_once" => DeductiveRule::decode(&reinstalled)
                .map_err(anyhow::Error::msg)?
                .stored_as(&read),
            _ => InductiveRule::decode(&reinstalled)
                .map_err(anyhow::Error::msg)?
                .stored_as(&read),
        };
        assert!(stored_as, "{name}: its body reads back under its identity");
    }
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    assert_eq!(
        viewed(&repo, session).await?,
        vec![text("alice"), text("bob")],
        "the upgraded rule derives for every account"
    );

    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.upgrade_rules().perform(session).await?;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

/// The bodies 0.5.0 stored for rules whose author left an optional field
/// blank, landed as a replica on that release holds them. Such a body
/// binds the field under its authored name beside a concept that no
/// longer has it. The upgrade reinstalls each as the rule with the field
/// left out, under that rule's identity, with the body this release
/// writes for it, and the deductive one derives for every account.
async fn release_blank_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    seed(&branch, session).await?;
    let mut changes = Changes::new();
    for name in ["optional_left_blank", "optional_left_blank_induced"] {
        for fact in installed_by(Build::ReleaseBlank, name) {
            fact.assert(&mut changes);
        }
    }
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;

    let upgraded = branch.upgrade_rules().perform(session).await?;
    let expected = [
        (
            "optional_left_blank",
            left_out()?.this(),
            left_out()?.encode(),
        ),
        (
            "optional_left_blank_induced",
            left_out_induced()?.this(),
            left_out_induced()?.encode(),
        ),
    ];
    for (name, identity, encoding) in expected {
        assert!(
            upgraded
                .reinstalled
                .contains(&(stored_by(Build::ReleaseBlank, name), identity.clone())),
            "{name}: reinstalled as the rule with the field left out: {upgraded:?}"
        );
        assert_eq!(
            stored_body(&repo, session, &identity).await?,
            encoding,
            "{name}: the body this release writes for the rule"
        );
    }
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    assert_eq!(
        viewed(&repo, session).await?,
        vec![text("alice"), text("bob")],
        "the upgraded rule derives for every account"
    );
    let branch = repo.branch("main").load().perform(session).await?;
    let again = branch.upgrade_rules().perform(session).await?;
    assert!(again.reinstalled.is_empty(), "{again:?}");
    assert!(again.rewritten.is_empty(), "{again:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_upgrades_a_release_rule_leaving_an_optional_field_blank_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    release_blank_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_upgrades_a_release_rule_leaving_an_optional_field_blank_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_a_release_rule_leaving_an_optional_field_blank_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    release_blank_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_upgrades_a_rule_a_build_since_893_stored_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    since_893_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_upgrades_a_rule_a_build_since_893_stored_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_a_rule_a_build_since_893_stored_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    since_893_scenario(&session, &peer).await
}

/// The identities this release gives the rules 0.5.0 stored. None is the
/// entity 0.5.0 stored it under, the rule that reads its variable again
/// included, which this defect never touched: each rule is reinstalled by
/// `upgrade_rules`, whatever field it binds.
#[dialog_common::test]
fn it_identifies_a_release_rule_binding_an_optional_field_as_this_release_does() -> Result<()> {
    let identities = [
        (
            "optional_bound_once",
            bound_once()?.this(),
            "rule:9XSjTVSdiERCTHNUxGY6kn8oi1QtGWeaM9r4H4r16ekR",
        ),
        (
            "optional_bound_again",
            bound_again()?.this(),
            "rule:4HspZESHZNr4hSQrUyTvjMy667DNTwyFxErUjea4DeJA",
        ),
        (
            "optional_bound_once_induced",
            bound_once_induced()?.this(),
            "rule:2cgrp63RzWRZccgSRvyTwMqjxdGk4g2ZEozNLrzGmUPc",
        ),
    ];
    assert_eq!(
        bound_once()?.this(),
        left_out()?.this(),
        "a variable used once on an optional field is the field left out"
    );
    assert_eq!(
        bound_once_induced()?.this(),
        left_out_induced()?.this(),
        "induced: a variable used once on an optional field is the field left out"
    );
    for (name, identity, pinned) in identities {
        assert_eq!(identity.to_string(), pinned, "{name}: its identity here");
        assert_ne!(
            identity,
            stored_by(Build::Release, name),
            "{name}: not the entity 0.5.0 stored it under"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_installs_a_rule_binding_an_optional_field_once_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    installed_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_upgrades_a_release_rule_binding_an_optional_field_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgraded_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_installs_a_rule_binding_an_optional_field_once_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_installs_a_rule_binding_an_optional_field_once_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    installed_scenario(&session, &peer).await
}

/// Native only, as above; the web run of
/// `it_upgrades_a_release_rule_binding_an_optional_field_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_upgrades_a_release_rule_binding_an_optional_field_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgraded_scenario(&session, &peer).await
}

/// The body an unreleased build between 0.5.0 and #932 wrote for a rule
/// whose premise left an optional field blank, in `format`: the field
/// gone from the premise's concept, its blank's binding kept.
fn interim_blank_body(format: u64) -> Result<Vec<u8>> {
    #[derive(serde::Serialize)]
    struct Envelope {
        format: u64,
        rule: Json,
    }
    Ok(serde_ipld_dagcbor::to_vec(&Envelope {
        format,
        rule: json!({
            "deduce": { "with": { "~0": { "as": "text:", "the": "account.view/name" } } },
            "when": [{
                "assert": { "with": { "#0": { "as": "text:", "the": "account/name" } } },
                "where": {
                    "#0": { "?": { "name": "~0" } },
                    "retired-at": { "?": {} },
                    "this": { "?": { "name": "this" } }
                }
            }]
        }),
    })?)
}

/// A body in format 4 or 5 that binds a name its concept does not have,
/// as unreleased builds between 0.5.0 and #932 wrote for a premise that
/// left an optional field blank, is read strictly and is no rule here:
/// it is judged undecodable, the binding named, derives nothing, and
/// `upgrade_rules` reports it undecodable and leaves it. Its rule has to
/// be installed again. Only the earlier formats, which 0.5.0 wrote, are
/// read with such a binding taken as absent.
async fn interim_blank_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    use crate::rules::error::{RuleError, judge};
    for format in [4, 5] {
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("main").open().perform(session).await?;
        seed(&branch, session).await?;
        let body = interim_blank_body(format)?;
        let entity = Entity::new()?;
        let judged = judge(&entity, &body);
        assert!(
            matches!(
                &judged,
                Err(RuleError::Undecodable { reason }) if reason.contains("unknown field `retired-at`")
            ),
            "format {format}: judged undecodable, the binding named: {judged:?}"
        );
        let mut changes = Changes::new();
        AttributeStatement {
            the: Relation::from(source_attr()),
            of: entity.clone(),
            is: Value::Bytes(body),
            cardinality: Some(Cardinality::Many),
        }
        .assert(&mut changes);
        arrive(&branch, session, changes).await?;
        branch.refresh(session).await?;
        assert_eq!(
            viewed(&repo, session).await?,
            Vec::<Value>::new(),
            "format {format}: the body derives nothing"
        );
        let upgraded = branch.upgrade_rules().perform(session).await?;
        assert_eq!(
            upgraded.undecodable,
            vec![entity.clone()],
            "format {format}: reported undecodable: {upgraded:?}"
        );
        assert!(
            upgraded.reinstalled.is_empty() && upgraded.rewritten.is_empty(),
            "format {format}: left as it is: {upgraded:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_an_interim_body_binding_a_field_its_concept_lacks_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    interim_blank_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_refuses_an_interim_body_binding_a_field_its_concept_lacks_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_an_interim_body_binding_a_field_its_concept_lacks_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    interim_blank_scenario(&session, &peer).await
}
