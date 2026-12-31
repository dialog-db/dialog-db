//! An inductive rule written as an effect keeps the attribute it fires on
//! in its body and beside it as `dialog.rule/trigger`, which a writer
//! finds it by to revoke it. What it is called is a `dialog.meta/name`
//! fact beside it and no part of it, which an upgrade moves with it.
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::canonical::Label;
use dialog_query::rule::source::maps_at;
use dialog_query::{InductiveRule, TypeError};
use futures_util::TryStreamExt as _;
use serde_json::json;

use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError};

/// A rule tagging a document by its title, as `transaction/induce.rs`
/// tests write it, where it has no such tag.
fn tagger() -> InductiveRule {
    serde_json::from_value(json!({
        "assert!": {
            "with": { "tag": { "the": "derived/tag", "as": "text:" } }
        },
        "when": [{
            "assert": {
                "with": { "title": { "the": "doc/title", "as": "text:" } }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "title": { "?": { "name": "tag" } }
            }
        }],
        "unless": [{
            "assert": {
                "with": { "tag": { "the": "derived/tag", "as": "text:" } }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "tag": { "?": { "name": "tag" } }
            }
        }]
    }))
    .expect("tagger rule compiles")
}

fn label(trigger: &str) -> Label {
    Label {
        trigger: Some(trigger.into()),
    }
}

fn symbol(name: &str) -> Value {
    Value::Symbol(name.parse().expect("a relation's name"))
}

/// The value the keyword `:name` is kept as, which `@name` writes.
fn keyword(name: &str) -> Value {
    Value::Entity(format!("{name}:").parse().expect("a keyword"))
}

/// What `branch` holds of `the` under `of`.
async fn values<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: &Entity,
) -> Result<Vec<Value>> {
    branch.refresh(session).await?;
    let facts: Vec<dialog_corpus::Fact> = branch
        .claims()
        .select(Selector::new().the(the.parse()?).of(of.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

/// The trigger is part of what the rule is: the same body labeled is
/// another rule, labeled with nothing the rule it was, and its body
/// decodes with it. A name is not: a body holding one, as an effect's did,
/// decodes as the rule it is without.
#[dialog_common::test]
fn an_effects_trigger_is_part_of_what_it_is_and_a_name_is_not() -> Result<()> {
    let plain = tagger();
    let flip = tagger().labeled(label("doc/title"))?;
    assert_ne!(flip.this(), plain.this());
    let named = InductiveRule::decode(&with(&flip.encode(), "name", "app/flip")?)
        .map_err(anyhow::Error::msg)?;
    assert_eq!(named.this(), flip.this());
    assert_eq!(named.encode(), flip.encode());
    assert_eq!(tagger().labeled(Label::default())?.this(), plain.this());
    assert_eq!(tagger().labeled(Label::default())?.encode(), plain.encode());
    let decoded = InductiveRule::decode(&flip.encode()).map_err(anyhow::Error::msg)?;
    assert_eq!(decoded.label(), &label("doc/title"));
    assert_eq!(decoded.this(), flip.this());
    Ok(())
}

/// An effect fires on an attribute it reads where it must hold: any other
/// trigger is refused when the rule is labeled, before anything is stored.
#[dialog_common::test]
fn an_effect_firing_on_what_it_does_not_read_is_refused() -> Result<()> {
    let unread = tagger().labeled(label("doc/body"));
    assert!(
        matches!(&unread, Err(TypeError::TypeInference { reason }) if reason.contains("doc/body")),
        "{unread:?}"
    );
    let untriggered = tagger().labeled(label("flip"));
    assert!(
        matches!(&untriggered, Err(TypeError::InvalidAttributeSyntax { actual }) if actual == "flip"),
        "{untriggered:?}"
    );
    Ok(())
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let flip = tagger().labeled(label("doc/title"))?;
    let rule = flip.this();

    // Installed, the rule's trigger stands beside its body.
    branch
        .transaction()
        .assert(flip.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(
        values(&branch, session, "dialog.rule/name", &rule)
            .await?
            .is_empty()
    );
    assert_eq!(
        values(&branch, session, "dialog.rule/trigger", &rule).await?,
        vec![symbol("doc/title")]
    );

    // It fires as the rule it labels does.
    let doc: Entity = "doc:1".parse()?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of(doc.clone())
                .is("hello".to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        values(&branch, session, "derived/tag", &doc).await?,
        vec![Value::String("hello".into())]
    );

    // An application writes neither its trigger nor what it is called:
    // each is refused, and nothing of the commit is written.
    let before = branch.revision();
    for the in [
        "dialog.rule/trigger",
        "dialog.rule/name",
        "dialog.meta/name",
    ] {
        let mut changes = Changes::new();
        changes.associate(
            the.parse()?,
            rule.clone(),
            symbol("app/forged"),
            dialog_corpus::Cardinality::Many,
        );
        let refused = branch
            .transaction()
            .assert(changes)
            .commit()
            .publish()
            .perform(session)
            .await;
        assert!(
            matches!(
                &refused,
                Err(CommitError::Fact(dialog_corpus::DialogCorpusError::ReservedRelation(said)))
                    if said.contains(the)
            ),
            "{refused:?}"
        );
        assert_eq!(branch.revision(), before, "nothing is written");
    }

    // Retracted, the rule takes its body and trigger with it.
    branch
        .transaction()
        .retract(flip)
        .commit()
        .publish()
        .perform(session)
        .await?;
    for the in ["dialog.rule/trigger", "dialog.rule/source"] {
        assert!(
            values(&branch, session, the, &said_at(the, &rule))
                .await?
                .is_empty(),
            "{the}"
        );
    }
    Ok(())
}

/// `body` with `key`, beside or in place of its `trigger`, set to
/// `value`: what a peer, or a replica running another build, may store.
fn with(body: &[u8], key: &str, value: &str) -> Result<Vec<u8>> {
    use ipld_core::ipld::Ipld;
    fn set(ipld: &mut Ipld, key: &str, value: &str) -> bool {
        match ipld {
            Ipld::Map(entries) if entries.contains_key("trigger") => {
                entries.insert(key.into(), Ipld::String(value.into()));
                true
            }
            Ipld::Map(entries) => entries.values_mut().any(|held| set(held, key, value)),
            Ipld::List(items) => items.iter_mut().any(|item| set(item, key, value)),
            _ => false,
        }
    }
    let mut ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    assert!(set(&mut ipld, key, value), "the body holds a trigger");
    Ok(serde_ipld_dagcbor::to_vec(&ipld)?)
}

/// Two effects stored while a name was part of the body, one body under
/// two names, each under an entity of its own, and one given a second name
/// beside it: an upgrade moves both to the one rule they are, which goes
/// by all three names, and a second upgrade has nothing to do.
async fn upgrade_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let flip = tagger().labeled(label("doc/title"))?;
    let mut changes = Changes::new();
    let mut record = |the: &str, of: &Entity, is: Value| -> Result<()> {
        let many = dialog_corpus::Cardinality::Many;
        changes.record(the.parse()?, of.clone(), is, many);
        Ok(())
    };
    let mut held = Vec::new();
    for (entity, name) in [("rule:one", "app/flip"), ("rule:two", "app/turn")] {
        let entity: Entity = entity.parse()?;
        let body = with(&flip.encode(), "name", name)?;
        record("dialog.rule/source", &entity, Value::Bytes(body))?;
        record("dialog.rule/trigger", &entity, symbol("doc/title"))?;
        record("dialog.rule/name", &entity, symbol(name))?;
        held.push(entity);
    }
    record("dialog.meta/name", &held[0], keyword("app/spin"))?;
    arrive(&branch, session, changes).await?;

    let upgraded = branch.migrate().perform(session).await?.rules;
    let mut moved = upgraded.reinstalled;
    moved.sort();
    let to = flip.this();
    assert_eq!(
        moved,
        held.iter()
            .map(|from| (from.clone(), to.clone()))
            .collect::<Vec<_>>()
    );
    for from in &held {
        for the in [
            "dialog.rule/source",
            "dialog.rule/trigger",
            "dialog.rule/name",
            "dialog.meta/name",
        ] {
            let left = values(&branch, session, the, &said_at(the, from)).await?;
            assert!(left.is_empty(), "{the} of {from}: {left:?}");
        }
    }
    let mut names: Vec<String> = values(&branch, session, "dialog.meta/name", &to)
        .await?
        .iter()
        .map(|name| format!("{name:?}"))
        .collect();
    names.sort();
    let mut expected: Vec<String> = ["app/flip", "app/turn", "app/spin"]
        .map(|name| format!("{:?}", keyword(name)))
        .into();
    expected.sort();
    assert_eq!(names, expected);
    assert_eq!(
        values(&branch, session, "dialog.rule/source", &to).await?,
        vec![flip.stored()]
    );

    let again = branch.migrate().perform(session).await?.rules;
    assert!(again.reinstalled.is_empty(), "{:?}", again.reinstalled);
    assert_eq!(again.revision, None);
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn an_upgrade_moves_an_effects_names_with_it_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgrade_scenario(&session, &peer).await
}

/// On the filesystem provider. Native only, as
/// `an_effect_is_stored_with_its_trigger_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn an_upgrade_moves_an_effects_names_with_it_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgrade_scenario(&session, &peer).await
}

/// What is said of a rule: its comment, its name, its source map, what an
/// application and a peer say of it.
const SAID: [&str; 5] = [
    "syntax.meta/description",
    "xyz.my/tag",
    "dialog.meta/name",
    "dialog.source/names",
    "dialog.some/thing",
];

fn said(the: &str, by: &str) -> Value {
    match the {
        "dialog.meta/name" => keyword(by),
        "dialog.source/names" => Value::Bytes(by.into()),
        _ => Value::String(by.into()),
    }
}

/// The entity `the` is said of `rule` on: its source maps are kept apart.
fn said_at(the: &str, rule: &Entity) -> Entity {
    match the {
        "dialog.source/names" => maps_at(rule),
        _ => rule.clone(),
    }
}

/// All that is said of a rule goes with it to the entity it has now, and a fact
/// that names the rule names that one. Two rules stored under one entity each
/// take what was said of it, and a fact that names it, which says neither, is
/// left. A rule that keeps its entity keeps its facts.
async fn said_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (flip, plain) = (tagger().labeled(label("doc/title"))?, tagger());
    let mut stays = serde_json::to_value(tagger())?.to_string();
    stays = stays.replace("doc/title", "doc/name");
    let stays: InductiveRule = serde_json::from_str(&stays)?;
    let install = branch.transaction().assert(stays.clone()).commit();
    install.publish().perform(session).await?;
    branch.refresh(session).await?;

    let (one, two): (Entity, Entity) = ("rule:one".parse()?, "rule:two".parse()?);
    let mut changes = Changes::new();
    let mut record = |the: &str, of: &Entity, is: Value| -> Result<()> {
        let many = dialog_corpus::Cardinality::Many;
        changes.record(the.parse()?, said_at(the, of), is, many);
        Ok(())
    };
    let source = "dialog.rule/source";
    let body = |name: &str| with(&flip.encode(), "name", name);
    record(source, &one, Value::Bytes(body("app/flip")?))?;
    record(source, &two, Value::Bytes(body("app/turn")?))?;
    record(source, &two, Value::Bytes(plain.encode()))?;
    for the in SAID {
        record(the, &one, said(the, "one"))?;
        record(the, &two, said(the, "two"))?;
        record(the, &stays.this(), said(the, "stays"))?;
    }
    let notes: [Entity; 3] = ["note:1".parse()?, "note:2".parse()?, "note:3".parse()?];
    for (note, rule) in notes.iter().zip([&one, &two, &stays.this()]) {
        record("about/rule", note, Value::Entity(rule.clone()))?;
    }
    arrive(&branch, session, changes).await?;

    let migrated = branch.migrate().perform(session).await?;
    assert_eq!(migrated.rules.reinstalled.len(), 3, "{migrated:?}");
    let sorted = |mut held: Vec<Value>| {
        held.sort_by_key(|value| format!("{value:?}"));
        held
    };
    for the in SAID {
        for from in [&one, &two] {
            assert_eq!(
                values(&branch, session, the, &said_at(the, from)).await?,
                vec![],
                "{the}"
            );
        }
        for (rule, by) in [
            (flip.this(), &["one", "two"][..]),
            (plain.this(), &["two"]),
            (stays.this(), &["stays"]),
        ] {
            let held = sorted(values(&branch, session, the, &said_at(the, &rule)).await?);
            let by = sorted(by.iter().map(|by| said(the, by)).collect());
            assert_eq!(held, by, "{the} of {rule}");
        }
    }
    for (note, rule) in notes.iter().zip([flip.this(), two, stays.this()]) {
        let held = values(&branch, session, "about/rule", note).await?;
        assert_eq!(held, vec![Value::Entity(rule)], "{note}");
    }

    let again = branch.migrate().perform(session).await?;
    assert_eq!(again.revision, None, "{again:?}");
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn an_upgrade_moves_what_is_said_of_a_rule_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    said_scenario(&session, &peer).await
}

/// On the filesystem provider. Native only, as
/// `an_effect_is_stored_with_its_trigger_on_a_filesystem_branch` says: the web
/// runs `an_upgrade_moves_what_is_said_of_a_rule_on_a_volatile_branch`.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn an_upgrade_moves_what_is_said_of_a_rule_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    said_scenario(&session, &peer).await
}

/// A `dialog.rule/name` no name can be made of, which a peer wrote, stops
/// no upgrade: it is left out and reported, and the rule moves with the
/// names it has.
async fn misnamed_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let flip = tagger().labeled(label("doc/title"))?;
    let from: Entity = "rule:one".parse()?;
    let mut misnamed: Vec<Value> = ["a/é", "a/b#c", "a/b/c", "1/2"].map(symbol).into();
    misnamed.push(Value::String("app/text".into()));
    misnamed.push(Value::Bytes(vec![1, 2]));
    let mut changes = Changes::new();
    let mut record = |the: &str, is: Value| -> Result<()> {
        let many = dialog_corpus::Cardinality::Many;
        changes.record(the.parse()?, from.clone(), is, many);
        Ok(())
    };
    let body = with(&flip.encode(), "name", "app/flip")?;
    record("dialog.rule/source", Value::Bytes(body))?;
    record("dialog.rule/trigger", symbol("doc/title"))?;
    record("dialog.rule/name", symbol("app/flip"))?;
    for name in &misnamed {
        record("dialog.rule/name", name.clone())?;
    }
    arrive(&branch, session, changes).await?;

    let upgraded = branch.migrate().perform(session).await?.rules;
    let to = flip.this();
    assert_eq!(upgraded.reinstalled, [(from.clone(), to.clone())]);
    assert_eq!(upgraded.misnamed.len(), misnamed.len());
    for name in misnamed {
        assert!(
            upgraded.misnamed.contains(&(from.clone(), name.clone())),
            "{name:?}"
        );
    }
    assert_eq!(
        values(&branch, session, "dialog.meta/name", &to).await?,
        [keyword("app/flip")]
    );
    assert!(
        values(&branch, session, "dialog.rule/name", &from)
            .await?
            .is_empty()
    );
    let again = branch.migrate().perform(session).await?.rules;
    assert_eq!((again.misnamed, again.revision), (vec![], None));
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn an_upgrade_leaves_out_what_is_no_name_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    misnamed_scenario(&session, &peer).await
}

/// On the filesystem provider. Native only, as
/// `an_effect_is_stored_with_its_trigger_on_a_filesystem_branch` says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn an_upgrade_leaves_out_what_is_no_name_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    misnamed_scenario(&session, &peer).await
}

/// The rules `branch` holds and does not read, as `dialog.rule/invalid`
/// answers them.
async fn invalid<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<Entity>> {
    use dialog_query::concept::query::ConceptQuery;
    use dialog_query::query::Output as _;
    use dialog_query::{Parameters, Term};
    branch.refresh(session).await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("reason".into(), Term::var("reason"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "reason": { "the": "dialog.rule/invalid", "as": "text:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows.iter().map(|row| row.entity().clone()).collect())
}

/// A body a peer stored whose trigger the rule does not read, which no
/// rule this release labels holds, arrives as a peer's data does: the
/// branch still commits, a rule it holds beside it still fires, the rule
/// is reported as invalid, and an upgrade lists it as undecodable and
/// leaves it.
async fn peer_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(tagger())
        .commit()
        .publish()
        .perform(session)
        .await?;

    let flip = tagger().labeled(label("doc/title"))?;
    let forged = flip.this();
    let body = with(&flip.encode(), "trigger", "doc/body")?;
    assert!(
        InductiveRule::decode(&body).is_err(),
        "no rule this release labels holds the body"
    );
    let mut changes = Changes::new();
    changes.record(
        "dialog.rule/source".parse()?,
        forged.clone(),
        Value::Bytes(body),
        dialog_corpus::Cardinality::Many,
    );
    arrive(&branch, session, changes).await?;

    let doc: Entity = "doc:1".parse()?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of(doc.clone())
                .is("hello".to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        values(&branch, session, "derived/tag", &doc).await?,
        vec![Value::String("hello".into())],
        "the rule beside it fires"
    );
    assert!(
        invalid(&branch, session).await?.contains(&forged),
        "the rule is reported as invalid"
    );
    let upgraded = branch.migrate().perform(session).await?.rules;
    assert!(
        upgraded.undecodable.contains(&forged),
        "{:?}",
        upgraded.undecodable
    );
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn a_peers_effect_of_a_trigger_it_does_not_read_is_set_aside_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    peer_scenario(&session, &peer).await
}

/// On the filesystem provider. Native only, as
/// `an_effect_is_stored_with_its_trigger_on_a_filesystem_branch`
/// says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn a_peers_effect_of_a_trigger_it_does_not_read_is_set_aside_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    peer_scenario(&session, &peer).await
}

/// On the volatile provider.
#[dialog_common::test]
async fn an_effect_is_stored_with_its_trigger_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `an_effect_is_stored_with_its_trigger_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn an_effect_is_stored_with_its_trigger_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
