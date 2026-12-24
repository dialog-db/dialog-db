//! Dormancy: an effect whose trigger's claim is revoked is kept and fires
//! on nothing, is reported under `dialog.rule/dormant`, and wakes when the
//! claim is declared again, its identity unchanged and nothing written
//! while it slept fired on wake.
//!
//! - An effect on an attribute never declared fires: a missing
//!   declaration is not a revocation.
//! - Revoking the claim (`Transaction::revoke`) puts the effects firing on
//!   it to sleep, from the commit that revokes it on, that commit's own
//!   writes included; a rule with no trigger beside it fires as before.
//! - Declaring it again wakes them, from that commit on, without firing on
//!   what was written while they slept; withdrawing the declaration
//!   (`undeclare`) wakes them too, to the state of a claim never declared.
//! - No rule is written or moves its identity on a revoke or a wake.
//! - An application's write of `dialog.attribute/revoked` is refused, and
//!   so is a revoke of an attribute under `dialog.`; neither writes.
//! - A peer's revocation, reassertion, and malformed revocations and
//!   declarations arrive through a pull, in either order with the rules:
//!   the branch opens and commits, unrelated rules and reads answer as
//!   before, and what names no identifier is set aside and reported.
//!
//! - A revocation is of an identifier, whichever entity holds it:
//!   declaring or withdrawing any attribute under the identifier lifts
//!   every revocation of it, a peer's on another entity among them, which
//!   `revoked()` lists with its entity; a standing declaration of one type
//!   beside a revocation of another keeps the effect awake.
//! - A fact an induction saw while the effect slept never fires; a fact
//!   that arrived by pull and was not yet induced when the effect wakes
//!   fires at the next induction; and, the mirror, a fact pulled while the
//!   effect was awake and not yet induced when a revoke commits never
//!   fires, the revoking commit's induction seeing it asleep.
//! - A peer's many revocations do not make a commit's dormancy work grow:
//!   the pulled head is scanned once, and no commit after it, declaring or
//!   not, scans again.
//! - Through a chain of staged links, each link's revocation or
//!   declaration counts from that link on.
//!
//! Each runs on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_common::Blake3Hash;
use dialog_corpus::{
    Cardinality, Changes, DialogCorpusError, Entity, Selector, Statement as _, Update as _, Value,
};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::declaration::{identifier_attr, revoked_attr};
use dialog_query::attribute::{AttributeDescriptor, Declaration, DeclarationError, The};
use dialog_query::rule::canonical::Label;
use dialog_query::{InductiveRule, Type};
use futures_util::TryStreamExt as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{Failing, Fault, arrive, test_repo};
use crate::rules::transient_attr;
use crate::{Branch, CommitError, Revoked, SetAsideDeclaration};

/// A rule writing `head`'s text from a document's title.
fn from_title(head: &str) -> InductiveRule {
    serde_json::from_value(json!({
        "assert!": {
            "with": { "tag": { "the": head, "as": "text:" } }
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
    .expect("the rule compiles")
}

/// The effect under test: `derived/tag` from a title, called `app/flip`
/// and firing on `doc/title`.
fn effect() -> Result<InductiveRule> {
    Ok(from_title("derived/tag").labeled(Label {
        name: Some("app/flip".into()),
        trigger: Some("doc/title".into()),
    })?)
}

/// A rule with no trigger beside it, reading what the effect reads.
fn plain() -> InductiveRule {
    from_title("derived/plain")
}

/// `doc/title`'s claim, the effect's trigger.
fn title() -> Result<AttributeDescriptor> {
    Ok(AttributeDescriptor::new(
        "doc/title".parse()?,
        "",
        Cardinality::One,
        Some(Type::String),
    ))
}

/// `doc/title`'s claim of many values: another attribute over the same
/// identifier.
fn titles() -> Result<AttributeDescriptor> {
    Ok(AttributeDescriptor::new(
        "doc/title".parse()?,
        "",
        Cardinality::Many,
        Some(Type::String),
    ))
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

/// The effects `branch` reports dormant, each with its trigger, sorted,
/// as `dialog.rule/dormant` answers them through a query.
async fn dormant<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<Vec<(Entity, Value)>> {
    use dialog_query::concept::query::ConceptQuery;
    use dialog_query::query::Output as _;
    use dialog_query::{Any, Parameters, Term};
    branch.refresh(session).await?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::<Any>::var("this"));
    terms.insert("trigger".into(), Term::<Any>::var("trigger"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": {
                "trigger": { "the": "dialog.rule/dormant", "as": "symbol:" }
            }}))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut found = rows
        .iter()
        .map(|row| {
            Ok((
                row.get::<Entity>("this")?,
                Value::Symbol(row.get::<dialog_corpus::Relation>("trigger")?),
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    found.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(found)
}

/// Pull `remote` into `local`, the branch named `main` of `repo`, and
/// open it again.
async fn pulled<S: PeerSpace>(
    repo: &crate::Repository<dialog_credentials::Credential>,
    local: &Branch,
    remote: &Branch,
    session: &Peer<S, Session>,
) -> Result<Branch> {
    local
        .pull(crate::Download::MinimalRanges)
        .from(remote)
        .perform(session)
        .await?;
    Ok(repo.branch("main").open().perform(session).await?)
}

fn symbol(name: &str) -> Value {
    Value::Symbol(name.parse().expect("a relation's name"))
}

/// Write `doc`'s title.
async fn titled<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    doc: &str,
) -> Result<Entity> {
    let entity: Entity = doc.parse()?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of(entity.clone())
                .is(format!("title of {doc}")),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(entity)
}

/// Whether the effect tagged `doc`.
async fn tagged<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    doc: &Entity,
) -> Result<bool> {
    Ok(!values(branch, session, "derived/tag", doc)
        .await?
        .is_empty())
}

/// Whether the rule with no trigger wrote for `doc`.
async fn plained<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    doc: &Entity,
) -> Result<bool> {
    Ok(!values(branch, session, "derived/plain", doc)
        .await?
        .is_empty())
}

/// A revoke puts the effect to sleep, a declaration wakes it, and its
/// identity holds throughout.
async fn revoke_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let effect = effect()?;
    let rule = effect.this();
    branch
        .transaction()
        .assert(effect.clone())
        .assert(plain())
        .commit()
        .publish()
        .perform(session)
        .await?;
    let body = values(&branch, session, "dialog.rule/source", &rule).await?;

    // Never declared, the trigger is not revoked: the effect fires.
    let first = titled(&branch, session, "doc:1").await?;
    assert!(tagged(&branch, session, &first).await?);
    assert!(dormant(&branch, session).await?.is_empty());
    assert_eq!(
        branch.attributes().revoked(session).await?,
        Revoked::default()
    );

    // Revoked, it sleeps, and says so; the rule beside it fires.
    branch
        .transaction()
        .revoke(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        dormant(&branch, session).await?,
        vec![(rule.clone(), symbol("doc/title"))]
    );
    assert_eq!(
        branch.attributes().revoked(session).await?.identifiers,
        vec!["doc/title".parse()?]
    );
    let second = titled(&branch, session, "doc:2").await?;
    assert!(
        !tagged(&branch, session, &second).await?,
        "a dormant effect fires on nothing"
    );
    assert!(
        plained(&branch, session, &second).await?,
        "a rule with no trigger fires"
    );
    assert_eq!(
        values(&branch, session, "dialog.rule/source", &rule).await?,
        body,
        "the effect is kept, as stored"
    );

    // Revoking it again writes nothing.
    let before = branch.revision();
    branch
        .transaction()
        .revoke(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        branch.revision(),
        before,
        "a revoked claim revoked again writes nothing"
    );

    // Declared again, it wakes: it fires on what is written from then
    // on, and not on what was written while it slept.
    branch
        .transaction()
        .declare(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(dormant(&branch, session).await?.is_empty());
    assert_eq!(
        branch.attributes().revoked(session).await?,
        Revoked::default()
    );
    assert!(
        !tagged(&branch, session, &second).await?,
        "what was written while it slept does not fire on wake"
    );
    let third = titled(&branch, session, "doc:3").await?;
    assert!(
        tagged(&branch, session, &third).await?,
        "a woken effect fires"
    );

    // A revoke in the commit writing a trigger stops that commit's firing;
    // a declaration in the commit writing one lets it fire.
    let fourth: Entity = "doc:4".parse()?;
    branch
        .transaction()
        .revoke(&title()?)?
        .assert(
            dialog_query::the!("doc/title")
                .of(fourth.clone())
                .is("four".to_owned()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(!tagged(&branch, session, &fourth).await?);
    assert!(plained(&branch, session, &fourth).await?);
    let fifth: Entity = "doc:5".parse()?;
    branch
        .transaction()
        .declare(&title()?)?
        .assert(
            dialog_query::the!("doc/title")
                .of(fifth.clone())
                .is("five".to_owned()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(tagged(&branch, session, &fifth).await?);

    // Withdrawing the declaration of a revoked claim leaves it as one
    // never declared: the effect fires.
    branch
        .transaction()
        .revoke(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(dormant(&branch, session).await?.len(), 1);
    branch
        .transaction()
        .undeclare(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(dormant(&branch, session).await?.is_empty());
    let sixth = titled(&branch, session, "doc:6").await?;
    assert!(tagged(&branch, session, &sixth).await?);

    // No identity moved: the rule is the one installed, stored as it was.
    assert_eq!(effect.this(), rule);
    assert_eq!(
        values(&branch, session, "dialog.rule/source", &rule).await?,
        body
    );
    assert_eq!(
        values(&branch, session, "dialog.rule/trigger", &rule).await?,
        vec![symbol("doc/title")]
    );
    Ok(())
}

/// An application does not write a revocation, and no attribute under
/// `dialog.` is revoked: each is refused before anything is written.
async fn refusal_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    titled(&branch, session, "doc:1").await?;
    let before = branch.revision();

    let mut changes = Changes::new();
    changes.associate(
        revoked_attr(),
        Entity::from(title()?),
        Value::String("doc/title".into()),
        Cardinality::Many,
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
                if said == "dialog.attribute/revoked"
        ),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");

    let engine =
        AttributeDescriptor::new("dialog.rule/trigger".parse()?, "", Cardinality::Many, None);
    let refused = branch.transaction().revoke(&engine).map(|_| ());
    assert!(
        matches!(&refused, Err(DeclarationError::Reserved(said)) if said == "dialog.rule/trigger"),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");
    assert_eq!(
        branch.attributes().revoked(session).await?,
        Revoked::default()
    );
    Ok(())
}

/// A peer's revocation, malformed revocations, an effect arriving after
/// the revocation, a malformed declaration, and the peer's reassertion
/// arrive through pulls.
async fn peer_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    let effect = effect()?;
    let rule = effect.this();
    local
        .transaction()
        .assert(effect.clone())
        .assert(plain())
        .commit()
        .publish()
        .perform(session)
        .await?;
    let first = titled(&local, session, "doc:1").await?;
    assert!(tagged(&local, session, &first).await?);
    let remote = repo.branch("remote").open().perform(session).await?;
    // The peer revokes the claim, and writes revocations that name no
    // identifier: a value that is not text, text naming no relation, and
    // an identifier under `dialog.`.
    let entity = Entity::from(title()?);
    let mut changes = Changes::new();
    changes.associate(
        revoked_attr(),
        entity.clone(),
        Value::String("doc/title".into()),
        Cardinality::Many,
    );
    let odd: [(Entity, Value); 3] = [
        ("the:odd-1".parse()?, Value::UnsignedInt(7)),
        ("the:odd-2".parse()?, Value::String("no relation".into())),
        (
            "the:odd-3".parse()?,
            Value::String("dialog.rule/source".into()),
        ),
    ];
    for (of, is) in &odd {
        changes.associate(revoked_attr(), of.clone(), is.clone(), Cardinality::Many);
    }
    arrive(&remote, session, changes).await?;
    let local = pulled(&repo, &local, &remote, session).await?;

    // The branch opens and reads; the effect sleeps, the rule beside it
    // fires, and what names no identifier is set aside and reported.
    assert!(
        tagged(&local, session, &first).await?,
        "what was read reads"
    );
    let revoked = local.attributes().revoked(session).await?;
    assert_eq!(revoked.identifiers, vec!["doc/title".parse()?]);
    let mut aside = revoked.set_aside.clone();
    aside.sort_by(|a, b| a.entity.cmp(&b.entity));
    assert!(
        matches!(
            aside.as_slice(),
            [
                SetAsideDeclaration {
                    reason: DeclarationError::NotText { .. },
                    ..
                },
                SetAsideDeclaration {
                    reason: DeclarationError::Identifier(_),
                    ..
                },
                SetAsideDeclaration {
                    reason: DeclarationError::Reserved(_),
                    ..
                },
            ]
        ),
        "{aside:?}"
    );
    assert_eq!(
        dormant(&local, session).await?,
        vec![(rule.clone(), symbol("doc/title"))]
    );
    let second = titled(&local, session, "doc:2").await?;
    assert!(!tagged(&local, session, &second).await?);
    assert!(plained(&local, session, &second).await?);

    // An effect arriving after the revocation sleeps as it arrives.
    let late = from_title("derived/late").labeled(Label {
        name: Some("app/late".into()),
        trigger: Some("doc/title".into()),
    })?;
    let mut changes = Changes::new();
    late.clone().assert(&mut changes);
    arrive(&remote, session, changes).await?;
    let local = pulled(&repo, &local, &remote, session).await?;
    let mut expected = vec![
        (rule.clone(), symbol("doc/title")),
        (late.this(), symbol("doc/title")),
    ];
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(dormant(&local, session).await?, expected);
    let third = titled(&local, session, "doc:3").await?;
    assert!(
        values(&local, session, "derived/late", &third)
            .await?
            .is_empty()
    );

    // A declaration under the identifier that does not decode declares
    // nothing: the claim stays revoked.
    let mut changes = Changes::new();
    let partial: Entity = "the:partial".parse()?;
    changes.associate(
        identifier_attr(),
        partial,
        Value::String("doc/title".into()),
        Cardinality::Many,
    );
    arrive(&remote, session, changes).await?;
    let local = pulled(&repo, &local, &remote, session).await?;
    assert_eq!(dormant(&local, session).await?.len(), 2);
    let fourth = titled(&local, session, "doc:4").await?;
    assert!(!tagged(&local, session, &fourth).await?);

    // The peer declares the claim again, beside the revocation it holds:
    // a declaration standing wakes both effects, and neither fires on
    // what was written while they slept.
    let mut changes = Changes::new();
    Declaration::of(&title()?)?.assert_into(&mut changes);
    arrive(&remote, session, changes).await?;
    let local = pulled(&repo, &local, &remote, session).await?;
    assert!(dormant(&local, session).await?.is_empty());
    assert!(!tagged(&local, session, &fourth).await?);
    let fifth = titled(&local, session, "doc:5").await?;
    assert!(tagged(&local, session, &fifth).await?);
    assert!(
        !values(&local, session, "derived/late", &fifth)
            .await?
            .is_empty()
    );
    assert_eq!(effect.this(), rule, "no identity moved");
    Ok(())
}

/// Two attributes over one identifier: a revocation of one beside a
/// declaration of the other leaves the effect awake, in one transaction
/// or two, and withdrawing the declaration lifts the revocation too.
async fn identifier_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(effect()?)
        .commit()
        .publish()
        .perform(session)
        .await?;

    // In two transactions: the declaration of the other type lifts the
    // revocation, and withdrawing it leaves the claim as never declared.
    branch
        .transaction()
        .revoke(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(dormant(&branch, session).await?.len(), 1);
    branch
        .transaction()
        .declare(&titles()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(dormant(&branch, session).await?.is_empty());
    assert!(
        branch
            .attributes()
            .revoked(session)
            .await?
            .revocations
            .is_empty()
    );
    let first = titled(&branch, session, "doc:1").await?;
    assert!(tagged(&branch, session, &first).await?);
    branch
        .transaction()
        .undeclare(&titles()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(dormant(&branch, session).await?.is_empty());
    let second = titled(&branch, session, "doc:2").await?;
    assert!(tagged(&branch, session, &second).await?);

    // In one transaction: last wins per attribute, so both stand, and the
    // declaration standing keeps the effect awake; the revocation is
    // held, and listed, until a declaration or withdrawal lifts it.
    let third: Entity = "doc:3".parse()?;
    branch
        .transaction()
        .revoke(&title()?)?
        .declare(&titles()?)?
        .assert(
            dialog_query::the!("doc/title")
                .of(third.clone())
                .is("three".to_owned()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(tagged(&branch, session, &third).await?);
    assert!(dormant(&branch, session).await?.is_empty());
    let revoked = branch.attributes().revoked(session).await?;
    assert!(revoked.identifiers.is_empty(), "{revoked:?}");
    assert_eq!(
        revoked.revocations,
        vec![(Entity::from(title()?), "doc/title".parse()?)]
    );
    branch
        .transaction()
        .undeclare(&titles()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        branch.attributes().revoked(session).await?,
        Revoked::default()
    );
    let fourth = titled(&branch, session, "doc:4").await?;
    assert!(tagged(&branch, session, &fourth).await?);
    Ok(())
}

/// A peer's revocation of the identifier on an entity that is not its
/// attribute's is a revocation all the same: the effect sleeps, the
/// revocation is listed with its entity, and withdrawing the claim here
/// lifts it.
async fn stray_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    let effect = effect()?;
    local
        .transaction()
        .assert(effect.clone())
        .commit()
        .publish()
        .perform(session)
        .await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let stray: Entity = "id:stray".parse()?;
    let other = Entity::from(AttributeDescriptor::new(
        "doc/other".parse()?,
        "",
        Cardinality::One,
        Some(Type::String),
    ));
    let mut changes = Changes::new();
    for of in [&stray, &other] {
        changes.associate(
            revoked_attr(),
            of.clone(),
            Value::String("doc/title".into()),
            Cardinality::Many,
        );
    }
    arrive(&remote, session, changes).await?;
    let local = pulled(&repo, &local, &remote, session).await?;

    assert_eq!(
        dormant(&local, session).await?,
        vec![(effect.this(), symbol("doc/title"))]
    );
    let revoked = local.attributes().revoked(session).await?;
    assert_eq!(revoked.identifiers, vec!["doc/title".parse()?]);
    let mut expected = vec![
        (stray.clone(), "doc/title".parse()?),
        (other.clone(), "doc/title".parse()?),
    ];
    expected.sort_by(|a: &(Entity, The), b| a.0.cmp(&b.0));
    assert_eq!(revoked.revocations, expected);
    assert!(revoked.set_aside.is_empty());
    let first = titled(&local, session, "doc:1").await?;
    assert!(!tagged(&local, session, &first).await?);

    local
        .transaction()
        .undeclare(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(dormant(&local, session).await?.is_empty());
    assert_eq!(
        local.attributes().revoked(session).await?,
        Revoked::default()
    );
    let second = titled(&local, session, "doc:2").await?;
    assert!(tagged(&local, session, &second).await?);
    Ok(())
}

/// A trigger fact that arrives by pull while the effect sleeps: induced
/// before the wake (`induce_first`), it is seen asleep and never fires;
/// not yet induced when the effect wakes, it fires at the waking commit,
/// the next induction.
async fn lag_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    induce_first: bool,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    local
        .transaction()
        .assert(effect()?)
        .revoke(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let doc: Entity = "doc:pulled".parse()?;
    let mut changes = Changes::new();
    changes.associate(
        "doc/title".parse()?,
        doc.clone(),
        Value::String("from a peer".into()),
        Cardinality::One,
    );
    arrive(&remote, session, changes).await?;
    let local = pulled(&repo, &local, &remote, session).await?;
    if induce_first {
        local.induce(session).await?;
    }
    assert!(!tagged(&local, session, &doc).await?);
    local
        .transaction()
        .declare(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        tagged(&local, session, &doc).await?,
        !induce_first,
        "a fact induced asleep never fires; one not yet induced fires at the wake"
    );
    Ok(())
}

async fn lag_unseen_scenario<S: PeerSpace>(s: &Peer<S, Session>, p: &Peer<S>) -> Result<()> {
    lag_scenario(s, p, false).await
}

async fn lag_seen_scenario<S: PeerSpace>(s: &Peer<S, Session>, p: &Peer<S>) -> Result<()> {
    lag_scenario(s, p, true).await
}

/// Through a chain of staged links, a revocation or a declaration counts
/// from its link on: a trigger in a link after a revoke sleeps, one after
/// a declare fires, and one before a revoke fires.
async fn chain_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(effect()?)
        .commit()
        .publish()
        .perform(session)
        .await?;

    let first: Entity = "doc:1".parse()?;
    branch
        .transaction()
        .revoke(&title()?)?
        .commit()
        .perform(session)
        .await?
        .assert(
            dialog_query::the!("doc/title")
                .of(first.clone())
                .is("one".to_owned()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(!tagged(&branch, session, &first).await?);
    assert_eq!(dormant(&branch, session).await?.len(), 1);

    let second: Entity = "doc:2".parse()?;
    branch
        .transaction()
        .declare(&title()?)?
        .commit()
        .perform(session)
        .await?
        .assert(
            dialog_query::the!("doc/title")
                .of(second.clone())
                .is("two".to_owned()),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(tagged(&branch, session, &second).await?);
    assert!(dormant(&branch, session).await?.is_empty());

    let third: Entity = "doc:3".parse()?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of(third.clone())
                .is("three".to_owned()),
        )
        .commit()
        .perform(session)
        .await?
        .transaction()
        .revoke(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(tagged(&branch, session, &third).await?);
    assert_eq!(dormant(&branch, session).await?.len(), 1);
    Ok(())
}

/// The mirror of [`lag_scenario`]: a trigger fact pulled while the
/// effect is awake, and not yet induced when a revoke commits, is seen
/// asleep by the revoking commit's induction, and never fires, not when
/// the effect wakes either.
async fn revoked_lag_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    local
        .transaction()
        .assert(effect()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let doc: Entity = "doc:pulled".parse()?;
    let mut changes = Changes::new();
    changes.associate(
        "doc/title".parse()?,
        doc.clone(),
        Value::String("from a peer".into()),
        Cardinality::One,
    );
    arrive(&remote, session, changes).await?;
    let local = pulled(&repo, &local, &remote, session).await?;
    assert!(
        !tagged(&local, session, &doc).await?,
        "a pull induces nothing"
    );
    local
        .transaction()
        .revoke(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(!tagged(&local, session, &doc).await?);
    local
        .transaction()
        .declare(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert!(
        !tagged(&local, session, &doc).await?,
        "a fact an induction saw asleep never fires"
    );
    let later = titled(&local, session, "doc:later").await?;
    assert!(tagged(&local, session, &later).await?);
    Ok(())
}

/// A peer's many revocations cost a branch one scan, at the head the pull
/// left: every commit after it, declaring, withdrawing, revoking or
/// writing a trigger, carries what the branch holds revoked, and none
/// scans the revocations again, so a commit's dormancy work does not
/// grow with how many the branch holds. The effects answer as before.
async fn many_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let local = repo.branch("main").open().perform(session).await?;
    local
        .transaction()
        .assert(effect()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let remote = repo.branch("remote").open().perform(session).await?;
    let mut changes = Changes::new();
    for at in 0..500 {
        let name = format!("bulk/a{at}");
        let attribute =
            AttributeDescriptor::new(name.parse()?, "", Cardinality::One, Some(Type::String));
        changes.associate(
            revoked_attr(),
            Entity::from(attribute),
            Value::String(name),
            Cardinality::Many,
        );
    }
    arrive(&remote, session, changes).await?;
    let local = pulled(&repo, &local, &remote, session).await?;

    let first = titled(&local, session, "doc:0").await?;
    assert!(tagged(&local, session, &first).await?);
    let scans = local.rule_cache().revocation_scans();
    assert!(
        scans >= 1,
        "the pulled head is scanned once an effect fires"
    );

    for at in 1..=5 {
        let unrelated = AttributeDescriptor::new(
            format!("unrelated/x{at}").parse()?,
            "",
            Cardinality::One,
            Some(Type::String),
        );
        let doc: Entity = format!("doc:{at}").parse()?;
        let transaction = local.transaction();
        let transaction = match at % 3 {
            0 => transaction.revoke(&unrelated)?,
            1 => transaction.declare(&unrelated)?,
            _ => transaction.undeclare(&unrelated)?,
        };
        transaction
            .assert(
                dialog_query::the!("doc/title")
                    .of(doc.clone())
                    .is(format!("title {at}")),
            )
            .commit()
            .publish()
            .perform(session)
            .await?;
        assert!(tagged(&local, session, &doc).await?, "doc:{at}");
    }
    assert_eq!(
        local.rule_cache().revocation_scans(),
        scans,
        "no commit after the pull scans the revocations again"
    );

    // A revocation of the trigger itself, written by a commit, is held by
    // what that commit carries: the effect sleeps, still with no scan.
    local
        .transaction()
        .revoke(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;
    let asleep = titled(&local, session, "doc:asleep").await?;
    assert!(!tagged(&local, session, &asleep).await?);
    assert_eq!(local.rule_cache().revocation_scans(), scans);
    Ok(())
}

macro_rules! on_both {
    ($volatile:ident, $filesystem:ident, $scenario:ident) => {
        #[dialog_common::test]
        async fn $volatile() -> Result<()> {
            let (session, peer) = test_session_with_peer().await;
            $scenario(&session, &peer).await
        }

        /// The scenario on the filesystem provider. A wasm build has no
        /// filesystem: there the volatile test of the same scenario runs it.
        #[cfg(not(target_arch = "wasm32"))]
        #[dialog_common::test]
        async fn $filesystem() -> Result<()> {
            let root = tempfile::tempdir()?;
            let (session, peer) = filesystem_session_with_peer(root.path()).await?;
            $scenario(&session, &peer).await
        }
    };
}

on_both!(
    it_keeps_an_effect_awake_beside_a_declaration_of_another_type_on_a_volatile_branch,
    it_keeps_an_effect_awake_beside_a_declaration_of_another_type_on_a_filesystem_branch,
    identifier_scenario
);
on_both!(
    it_honours_and_lists_a_revocation_on_another_entity_on_a_volatile_branch,
    it_honours_and_lists_a_revocation_on_another_entity_on_a_filesystem_branch,
    stray_scenario
);
on_both!(
    it_fires_a_pulled_fact_not_yet_induced_at_the_wake_on_a_volatile_branch,
    it_fires_a_pulled_fact_not_yet_induced_at_the_wake_on_a_filesystem_branch,
    lag_unseen_scenario
);
on_both!(
    it_never_fires_a_fact_induced_asleep_on_a_volatile_branch,
    it_never_fires_a_fact_induced_asleep_on_a_filesystem_branch,
    lag_seen_scenario
);
on_both!(
    it_counts_a_revocation_from_its_link_on_a_volatile_branch,
    it_counts_a_revocation_from_its_link_on_a_filesystem_branch,
    chain_scenario
);

#[dialog_common::test]
async fn it_puts_an_effect_to_sleep_and_wakes_it_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    revoke_scenario(&session, &peer).await
}

/// [`revoke_scenario`] on the filesystem provider. A wasm build has no
/// filesystem: there `it_puts_an_effect_to_sleep_and_wakes_it_on_a_volatile_branch`
/// runs the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_puts_an_effect_to_sleep_and_wakes_it_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    revoke_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_refuses_a_revocation_an_application_writes_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    refusal_scenario(&session, &peer).await
}

/// [`refusal_scenario`] on the filesystem provider. A wasm build has no
/// filesystem: there `it_refuses_a_revocation_an_application_writes_on_a_volatile_branch`
/// runs the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_revocation_an_application_writes_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    refusal_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_takes_a_peers_revocation_and_reassertion_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    peer_scenario(&session, &peer).await
}

/// [`peer_scenario`] on the filesystem provider. A wasm build has no
/// filesystem: there `it_takes_a_peers_revocation_and_reassertion_on_a_volatile_branch`
/// runs the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_takes_a_peers_revocation_and_reassertion_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    peer_scenario(&session, &peer).await
}
on_both!(
    it_never_fires_a_pulled_fact_a_revoking_commit_sees_asleep_on_a_volatile_branch,
    it_never_fires_a_pulled_fact_a_revoking_commit_sees_asleep_on_a_filesystem_branch,
    revoked_lag_scenario
);
on_both!(
    it_scans_a_peers_revocations_once_whatever_commits_follow_on_a_volatile_branch,
    it_scans_a_peers_revocations_once_whatever_commits_follow_on_a_filesystem_branch,
    many_scenario
);

/// [`titled`], through a storage that fails where the test says.
async fn titled_through<S: PeerSpace>(
    branch: &Branch,
    env: &Failing<Peer<S, Session>>,
    doc: &str,
) -> Result<Entity, CommitError> {
    let entity: Entity = doc.parse().expect("an entity");
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of(entity.clone())
                .is(format!("title of {doc}")),
        )
        .commit()
        .publish()
        .perform(env)
        .await?;
    Ok(entity)
}

/// Commits past dormant effects, one of whose markers (whether what it
/// concludes is a command) lies in a block that does not read.
///
/// Nothing the commit does depends on the marker, as the effect fires on
/// nothing. So a block that no store holds, or that its remote does not
/// answer for, does not stop it. A storage of this replica that fails is
/// not passed over: the commit fails with its error, writes nothing, and
/// lands once the storage answers.
async fn marker_scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    const EFFECTS: usize = 40;
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction().assert(plain());
    let mut concluded = Vec::new();
    for index in 0..EFFECTS {
        let effect = from_title(&format!("derived/tag{index}")).labeled(Label {
            name: Some(format!("app/flip{index}")),
            trigger: Some("doc/title".into()),
        })?;
        concluded.push(effect.conclusion().this());
        transaction = transaction.assert(effect);
    }
    // Notes between the concepts' names, so that their markers, which no
    // effect here has, are looked for in more than one block.
    let letters = ('1'..='9').chain('A'..='Z').chain('a'..='z');
    let between = letters.flat_map(|letter| (0..10).map(move |index| (letter, index)));
    for (letter, index) in between {
        transaction = transaction.assert(
            dialog_query::the!("filler/note")
                .of(format!("concept:{letter}{index}").parse::<Entity>()?)
                .is("n".repeat(300)),
        );
    }
    transaction.commit().publish().perform(session).await?;
    branch
        .transaction()
        .revoke(&title()?)?
        .commit()
        .publish()
        .perform(session)
        .await?;

    // A marker in a block that the commit reads for nothing else, which it
    // shows by landing without it.
    let env = Failing::new(session.clone());
    let mut apart = None;
    for (index, concept) in concluded.iter().enumerate() {
        branch.refresh(session).await?;
        let before = branch.revision();
        let asked = Failing::new(session.clone());
        let marker = Selector::new().the(transient_attr()).of(concept.clone());
        let _: Vec<dialog_corpus::Fact> = branch
            .claims()
            .select(marker)
            .to_owned()
            .perform(&asked)
            .await?
            .try_collect()
            .await?;
        let root = before.as_ref().map(|head| *head.tree.hash());
        for block in asked.asked() {
            if root.is_some_and(|root| Blake3Hash::from(root) == block) {
                continue;
            }
            env.heal();
            env.fault(block.clone(), Fault::Absent);
            let failed = env.failed();
            let opened = repo.branch("main").open().perform(&env).await?;
            let landed = titled_through(&opened, &env, &format!("doc:{index}")).await;
            if let Ok(doc) = landed
                && env.failed() > failed
            {
                env.heal();
                apart = Some((block, doc));
                break;
            }
        }
        if apart.is_some() {
            break;
        }
    }
    let (block, first) = apart.context("a marker lies apart from what the commit reads")?;
    assert!(
        plained(&branch, session, &first).await?,
        "past an absent marker the rule beside the dormant effects fires"
    );

    for (fault, lands) in [
        (Fault::Away, true),
        (Fault::Tampered, true),
        (Fault::Fails, false),
        (Fault::Corrupt, false),
    ] {
        // Another rule, after which no marker is remembered.
        branch.refresh(session).await?;
        let another = from_title(&format!("derived/{fault:?}").to_lowercase());
        branch
            .transaction()
            .assert(another.labeled(Label {
                name: Some("app/another".into()),
                trigger: Some("doc/title".into()),
            })?)
            .commit()
            .publish()
            .perform(session)
            .await?;
        let before = branch.revision();
        let opened = repo.branch("main").open().perform(&env).await?;
        env.fault(block.clone(), fault);
        let failed = env.failed();
        let name = format!("doc:{fault:?}").to_lowercase();
        let landed = titled_through(&opened, &env, &name).await;
        assert!(env.failed() > failed, "{fault:?}: the marker was read");
        env.heal();
        branch.refresh(session).await?;
        let doc: Entity = name.parse()?;
        if lands {
            landed.with_context(|| format!("{fault:?}"))?;
        } else {
            let error = landed.unwrap_err();
            assert!(
                matches!(
                    error,
                    CommitError::Fact(DialogCorpusError::Storage(_) | DialogCorpusError::Tree(_))
                ),
                "{fault:?}: {error:?}"
            );
            assert_eq!(branch.revision(), before, "{fault:?}: nothing was written");
            assert!(!plained(&branch, session, &doc).await?);
            titled_through(&opened, &env, &name).await?;
        }
        assert!(plained(&branch, session, &doc).await?, "{fault:?}");
    }
    Ok(())
}
on_both!(
    it_commits_past_a_dormant_effect_whose_marker_does_not_read_on_a_volatile_branch,
    it_commits_past_a_dormant_effect_whose_marker_does_not_read_on_a_filesystem_branch,
    marker_scenario
);
