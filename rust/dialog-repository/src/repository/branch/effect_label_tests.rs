//! An inductive rule written as an effect, called by a name and firing on
//! a trigger, keeps both in its body and beside it as `dialog.rule/name`
//! and `dialog.rule/trigger`, which a writer finds it by to revoke it.
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::canonical::Label;
use dialog_query::{InductiveRule, TypeError};
use futures_util::TryStreamExt as _;
use serde_json::json;

use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError};

/// A rule tagging a document by its title, as `transaction/induce.rs`
/// tests write it.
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
        }]
    }))
    .expect("tagger rule compiles")
}

fn label(name: &str, trigger: &str) -> Label {
    Label {
        name: Some(name.into()),
        trigger: Some(trigger.into()),
    }
}

fn symbol(name: &str) -> Value {
    Value::Symbol(name.parse().expect("a relation's name"))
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

/// The name and the trigger are part of what the rule is: the same body
/// labeled is another rule, labeled with nothing the rule it was, and
/// its body decodes with both.
#[dialog_common::test]
fn an_effects_name_and_trigger_are_part_of_what_it_is() -> Result<()> {
    let plain = tagger();
    let flip = tagger().labeled(label("app/flip", "doc/title"))?;
    let other = tagger().labeled(label("app/other", "doc/title"))?;
    assert_ne!(flip.this(), plain.this());
    assert_ne!(flip.this(), other.this());
    assert_eq!(tagger().labeled(Label::default())?.this(), plain.this());
    assert_eq!(tagger().labeled(Label::default())?.encode(), plain.encode());
    let decoded = InductiveRule::decode(&flip.encode()).map_err(anyhow::Error::msg)?;
    assert_eq!(decoded.label(), &label("app/flip", "doc/title"));
    assert_eq!(decoded.this(), flip.this());
    Ok(())
}

/// An effect fires on an attribute it reads where it must hold, and is
/// called by a relation's name: any other trigger or name is refused when
/// the rule is labeled, before anything is stored.
#[dialog_common::test]
fn an_effect_firing_on_what_it_does_not_read_is_refused() -> Result<()> {
    let unread = tagger().labeled(label("app/flip", "doc/body"));
    assert!(
        matches!(&unread, Err(TypeError::TypeInference { reason }) if reason.contains("doc/body")),
        "{unread:?}"
    );
    let unnamed = tagger().labeled(label("flip", "doc/title"));
    assert!(
        matches!(&unnamed, Err(TypeError::InvalidAttributeSyntax { actual }) if actual == "flip"),
        "{unnamed:?}"
    );
    let untriggered = tagger().labeled(label("app/flip", "flip"));
    assert!(
        matches!(&untriggered, Err(TypeError::InvalidAttributeSyntax { actual }) if actual == "flip"),
        "{untriggered:?}"
    );
    Ok(())
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let flip = tagger().labeled(label("app/flip", "doc/title"))?;
    let rule = flip.this();

    // Installed, the rule's name and trigger stand beside its body.
    branch
        .transaction()
        .assert(flip.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        values(&branch, session, "dialog.rule/name", &rule).await?,
        vec![symbol("app/flip")]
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

    // An application does not write either: a name written beside the
    // rule is refused, and nothing of the commit is written.
    let before = branch.revision();
    let mut changes = Changes::new();
    changes.associate(
        "dialog.rule/name".parse()?,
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
                if said.contains("dialog.rule/name")
        ),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");

    // A name a peer wrote beside the rule, which its body does not hold,
    // arrives and is held: a branch does not trust an index fact for what
    // the rule is called, and what finds an effect by its name reads the
    // name its body holds. Re-installing the rule leaves it, as an
    // unchanged rule writes nothing a commit settles.
    let mut changes = Changes::new();
    changes.record(
        "dialog.rule/name".parse()?,
        rule.clone(),
        symbol("app/forged"),
        dialog_corpus::Cardinality::Many,
    );
    arrive(&branch, session, changes).await?;
    let held = values(&branch, session, "dialog.rule/name", &rule).await?;
    assert!(
        held.contains(&symbol("app/forged")) && held.contains(&symbol("app/flip")),
        "{held:?}"
    );
    let stored = values(&branch, session, "dialog.rule/source", &rule).await?;
    let [Value::Bytes(body)] = stored.as_slice() else {
        panic!("one body: {stored:?}");
    };
    assert_eq!(
        InductiveRule::decode(body)
            .map_err(anyhow::Error::msg)?
            .label(),
        &label("app/flip", "doc/title"),
        "the body holds the name the rule was given"
    );

    // Retracted, the rule takes its body, name and trigger with it, and
    // the commit settling the rule's entity withdraws the name the peer
    // wrote too, as no body left there holds it.
    branch
        .transaction()
        .retract(flip)
        .commit()
        .publish()
        .perform(session)
        .await?;
    for the in [
        "dialog.rule/name",
        "dialog.rule/trigger",
        "dialog.rule/source",
    ] {
        assert!(
            values(&branch, session, the, &rule).await?.is_empty(),
            "{the}"
        );
    }
    Ok(())
}

/// `body` with its `trigger` set to `trigger`: what a peer, or a replica
/// running another build, may store, which no rule this release labels
/// holds.
fn retriggered(body: &[u8], trigger: &str) -> Result<Vec<u8>> {
    use ipld_core::ipld::Ipld;
    fn set(ipld: &mut Ipld, trigger: &str) -> bool {
        match ipld {
            Ipld::Map(entries) => match entries.get_mut("trigger") {
                Some(held) => {
                    *held = Ipld::String(trigger.into());
                    true
                }
                None => entries.values_mut().any(|value| set(value, trigger)),
            },
            Ipld::List(items) => items.iter_mut().any(|item| set(item, trigger)),
            _ => false,
        }
    }
    let mut ipld: Ipld = serde_ipld_dagcbor::from_slice(body)?;
    assert!(set(&mut ipld, trigger), "the body holds a trigger");
    Ok(serde_ipld_dagcbor::to_vec(&ipld)?)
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

    let flip = tagger().labeled(label("app/flip", "doc/title"))?;
    let forged = flip.this();
    let body = retriggered(&flip.encode(), "doc/body")?;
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
    let upgraded = branch.upgrade_rules().perform(session).await?;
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
/// `an_effect_is_stored_with_its_name_and_trigger_on_a_filesystem_branch`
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
async fn an_effect_is_stored_with_its_name_and_trigger_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `an_effect_is_stored_with_its_name_and_trigger_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn an_effect_is_stored_with_its_name_and_trigger_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
