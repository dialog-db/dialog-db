//! Whether a rule derives a relation is looked up by the relation's keys
//! and kept, a no as a yes is.
//!
//! A kept no must fall when a rule deriving the relation arrives on any
//! layer rules are read from, and a kept yes when the last such rule
//! goes; anything else, a commit of plain facts or of a rule deriving
//! another relation, changes no answer. Run on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::slice::from_ref;
use std::sync::Arc;

use anyhow::Result;
use dialog_corpus::{
    Changes, Entity, Relation as CorpusRelation, Statement as _, Value, memory_layer,
};
use dialog_effects::authority::Identify;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::statement::Reach;
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, DeductiveRule, DeductiveRuleDescriptor,
    Relation, Term,
};
use serde_json::json;

use super::session::{Composite, QueryEnv, shared_metadata};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::repository::source::{Live, View};
use crate::rules::Earlier;
use crate::{Branch, session_layer};

fn relation(the: &str) -> Result<Relation> {
    Ok(Relation::from(the.parse::<CorpusRelation>()?))
}

/// `head` for each `body`.
fn rule(head: &str, body: &str) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": head, "as": "text:" } } },
        "when": [{
            "assert": { "with": { "value": { "the": body, "as": "text:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "value" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

fn fact(the: &str, of: &str) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: relation(the)?,
        of: of.parse::<Entity>()?,
        is: Value::String("written".into()),
        cardinality: Some(Cardinality::Many),
    })
}

/// A read of every fact of `the`, written and deduced.
fn read(the: &str) -> Result<AttributeQuery> {
    Ok(AttributeQuery::new(
        Term::from(relation(the)?),
        Term::<Entity>::var("this"),
        Term::var("value"),
        Term::blank(),
        None,
    ))
}

async fn rows<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<usize> {
    let query = branch.query();
    let rows = query.select(read("l/title")?);
    Ok(rows.perform(session).try_vec().await?.len())
}

/// How many keys `branch` looks up to answer a read, and its rows.
async fn asked<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<(usize, usize)> {
    let before = branch.rule_cache().looked_up();
    let rows = rows(branch, session).await?;
    Ok((branch.rule_cache().looked_up() - before, rows))
}

/// One source fact and no rule: a read of `l/title` keeps that nothing
/// derives it. Then a rule deriving it arrives, and goes, on each layer.
async fn layers<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    let title = rule("l/title", "s/title")?;
    branch
        .transaction()
        .assert(fact("s/title", "id:a")?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(asked(&branch, session).await?, (2, 0), "its two keys");
    assert_eq!(asked(&branch, session).await?, (0, 0), "both kept");

    // The query's own changes.
    let query = branch.with(&title);
    let laid = query.select(read("l/title")?);
    assert_eq!(laid.perform(session).try_vec().await?.len(), 1);
    assert_eq!(rows(&branch, session).await?, 0, "gone with the query");

    // A transaction's staged layer.
    let transaction = branch.transaction().assert(&title);
    {
        let query = transaction.query();
        let staged = query.select(read("l/title")?);
        assert_eq!(staged.perform(session).try_vec().await?.len(), 1);
    }
    drop(transaction);
    assert_eq!(
        rows(&branch, session).await?,
        0,
        "gone with the transaction"
    );

    // The branch's session overlay.
    branch.overlay().assert(&title)?;
    assert_eq!(rows(&branch, session).await?, 1);
    branch.overlay().retract(&title)?;
    assert_eq!(rows(&branch, session).await?, 0, "gone from the overlay");

    // A memory layer of a stack over the branch.
    let stack = branch.stack().perform(session).await?;
    let through = async || -> Result<usize> {
        let query = stack.query();
        let rows = query.select(read("l/title")?);
        Ok(rows.perform(session).try_vec().await?.len())
    };
    assert_eq!(through().await?, 0);
    stack
        .transaction()
        .assert(title.clone().at(session_layer()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(through().await?, 1);
    assert_eq!(rows(&branch, session).await?, 0, "the branch holds no rule");
    stack
        .transaction()
        .retract(title.clone().at(session_layer()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(through().await?, 0, "gone from the stack's layer");

    // A peer's rule, arriving in the tree.
    let mut changes = Changes::new();
    (&title).assert(&mut changes);
    arrive(&branch, session, changes).await?;
    assert_eq!(rows(&branch, session).await?, 1);
    branch
        .transaction()
        .retract(&title)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(rows(&branch, session).await?, 0, "gone from the tree");
    Ok(())
}

/// A commit of plain facts leaves what was kept standing: the read after
/// it looks nothing up. One of a rule deriving another relation is a
/// change of the rules, so the read's own two keys are looked up again,
/// and no more, however many rules there are.
async fn standing<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    let mut transaction = branch.transaction();
    for n in 0..20 {
        transaction = transaction.assert(&rule(&format!("u{n}/title"), "s/title")?);
    }
    transaction.commit().publish().perform(session).await?;
    assert_eq!(asked(&branch, session).await?, (2, 0));

    branch
        .transaction()
        .assert(fact("l/title", "id:b")?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(asked(&branch, session).await?, (0, 1), "no rule changed");

    branch
        .transaction()
        .assert(&rule("other/title", "s/title")?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(asked(&branch, session).await?, (2, 1), "a rule changed");
    Ok(())
}

/// Whether a rule derives `l/title` where the state read is the one before
/// `arrived` did: asked twice, so of storage and then of what was kept.
async fn derived_without<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    arrived: &[&DeductiveRule],
) -> Result<bool> {
    let revision = branch.revision();
    let view = View::at(Live::from(branch), revision.as_ref());
    let identity = Identify.perform(session).await?;
    let overlay = shared_metadata(from_ref(&view), &identity);
    let mut composite = Composite::of(view.into_source());
    let arrived: Vec<_> = arrived
        .iter()
        .map(|rule| (memory_layer(), rule.this()))
        .collect();
    let earlier = Earlier {
        without: arrived,
        ..Earlier::default()
    };
    composite.earlier = (!earlier.without.is_empty()).then(|| Arc::new(earlier));
    let env = QueryEnv::over(composite, overlay, session);
    let title = Reach::Relation("l/title".parse()?);
    let derived = env.derives(&title).await?;
    assert_eq!(env.derives(&title).await?, derived, "the kept answer");
    Ok(derived)
}

/// A read of the state before a rule arrived finds no rule it brought, and
/// still finds another that derives the relation; a read of the state now
/// finds both. None is served what another keeps.
#[dialog_common::test]
async fn it_does_not_find_a_rule_read_as_not_yet_arrived() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let branch = repository.branch("main").open().perform(&session).await?;
    let (one, other) = (rule("l/title", "s/title")?, rule("l/title", "s/name")?);
    branch
        .transaction()
        .assert(&one)
        .assert(&other)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    assert!(derived_without(&branch, &session, &[]).await?);
    assert!(derived_without(&branch, &session, &[&one]).await?);
    assert!(derived_without(&branch, &session, &[&other]).await?);
    assert!(!derived_without(&branch, &session, &[&one, &other]).await?);
    assert!(derived_without(&branch, &session, &[]).await?);
    Ok(())
}

#[dialog_common::test]
async fn it_forgets_a_kept_answer_when_a_layer_s_rules_change_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    layers(&session, &peer).await
}

/// The filesystem provider is native only. In the browser,
/// `it_forgets_a_kept_answer_when_a_layer_s_rules_change_on_a_volatile_branch`
/// runs the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_forgets_a_kept_answer_when_a_layer_s_rules_change_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    layers(&session, &peer).await
}

#[dialog_common::test]
async fn it_keeps_an_answer_while_no_rule_changes_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    standing(&session, &peer).await
}

/// The filesystem provider is native only. In the browser,
/// `it_keeps_an_answer_while_no_rule_changes_on_a_volatile_branch` runs
/// the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_an_answer_while_no_rule_changes_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    standing(&session, &peer).await
}
