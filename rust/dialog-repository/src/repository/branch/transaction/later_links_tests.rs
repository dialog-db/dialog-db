//! A batch on a branch reads the branch's schema metadata, as a commit
//! does: publishing a chain stores what publishing its links one at a
//! time stores (dialog-db/dialog-db#1258). Run on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Relation, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation as QueryRelation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::{AttributeQuery, InductiveRule, Premise, Proposition, Term};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::placement::revision_entity;
use crate::{Branch, Revision};

/// A rule storing, for each tag, the revision the branch stood at when the
/// tag arrived.
fn stamp_rule() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": { "with": { "value": {
            "the": "doc/at", "as": "Entity", "cardinality": "many"
        } } },
        "when": [
            {
                "assert": { "with": { "tag": {
                    "the": "doc/tag", "as": "text:", "cardinality": "many"
                } } },
                "where": {
                    "this": { "?": { "name": "this" } },
                    "tag": { "?": { "name": "tag" } }
                }
            },
            {
                "assert": { "with": { "value": {
                    "the": "dialog.branch/revision", "as": "Entity"
                } } },
                "where": {
                    "this": { "?": { "name": "b" } },
                    "value": { "?": { "name": "value" } }
                }
            }
        ]
    }))?)
}

/// One more `doc/tag` of `doc:1`.
fn tag(value: &str) -> Result<Changes> {
    let mut changes = Changes::new();
    changes.associate(
        "doc/tag".parse()?,
        "doc:1".parse()?,
        Value::String(value.into()),
        Cardinality::Many,
    );
    Ok(changes)
}

/// A read of every value of `the`, of any entity, into `?v`.
fn values_of(the: &str) -> Result<PremiseQuery> {
    let query = AttributeQuery::new(
        Term::from(QueryRelation::from(the.parse::<Relation>()?)),
        Term::<Entity>::var("e"),
        Term::var("v"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    );
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::Attribute(Box::new(query)))],
        ["v"],
    )?)
}

/// The entities among the values of `rows`, sorted.
fn entities(rows: &[PremiseRow]) -> Vec<Entity> {
    let mut entities: Vec<Entity> = rows
        .iter()
        .filter_map(|row| match row.get("v") {
            Some(Value::Entity(entity)) => Some(entity.clone()),
            _ => None,
        })
        .collect();
    entities.sort();
    entities
}

/// The revisions `doc/at` holds on `branch`.
async fn stamps<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) -> Result<Vec<Entity>> {
    let rows: Vec<PremiseRow> = branch
        .query()
        .select(values_of("doc/at")?)
        .perform(env)
        .try_vec()
        .await?;
    Ok(entities(&rows))
}

/// A branch of its own holding [`stamp_rule`].
async fn stamping<S: PeerSpace>(
    (session, peer): &(Peer<S, Session>, Peer<S>),
    name: &str,
) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch(name).open().perform(session).await?;
    branch
        .transaction()
        .assert(stamp_rule()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(branch)
}

/// The revision entities `heads` name, sorted.
fn named(heads: &[Revision]) -> Vec<Entity> {
    let mut named: Vec<Entity> = heads
        .iter()
        .filter_map(|head| match revision_entity(head) {
            Value::Entity(entity) => Some(entity),
            _ => None,
        })
        .collect();
    named.sort();
    named
}

/// Three links store a row each, naming the revision each was built on, as
/// three commits do.
async fn stores_what_commits_store<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;

    let apart = stamping(&peers, "apart").await?;
    let mut heads = Vec::new();
    for value in ["a", "b", "c"] {
        heads.extend(apart.revision());
        apart
            .transaction()
            .assert(tag(value)?)
            .commit()
            .publish()
            .perform(env)
            .await?;
    }
    assert_eq!(stamps(&apart, env).await?, named(&heads), "commits");

    let chained = stamping(&peers, "chained").await?;
    let mut heads = Vec::from_iter(chained.revision());
    let mut batch = chained
        .transaction()
        .assert(tag("a")?)
        .commit()
        .perform(env)
        .await?;
    for value in ["b", "c"] {
        heads.push(batch.revision());
        batch = batch.assert(tag(value)?).commit().perform(env).await?;
    }
    batch.publish().perform(env).await?;
    assert_eq!(heads.len(), 3);
    assert_eq!(stamps(&chained, env).await?, named(&heads), "a chain");
    Ok(())
}

#[dialog_common::test]
async fn it_stores_from_a_batch_what_its_links_published_apart_store() -> Result<()> {
    stores_what_commits_store(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stores_from_a_batch_what_its_links_published_apart_store_on_the_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    stores_what_commits_store(filesystem_session_with_peer(root.path()).await?).await
}

/// A read of a batch, and one inside its next transaction, say the branch
/// stands at the tip of the chain.
#[dialog_common::test]
async fn it_reads_the_branch_at_the_tip_of_a_batch() -> Result<()> {
    let peers = test_session_with_peer().await;
    let env = &peers.0;
    let branch = stamping(&peers, "main").await?;
    let batch = branch
        .transaction()
        .assert(tag("a")?)
        .commit()
        .perform(env)
        .await?;
    let tip = named(&[batch.revision()]);
    let query = values_of("dialog.branch/revision")?;
    let rows: Vec<PremiseRow> = batch
        .query()
        .select(query.clone())
        .perform(env)
        .try_vec()
        .await?;
    assert_eq!(entities(&rows), tip, "of the batch");
    let next = batch.transaction();
    let rows: Vec<PremiseRow> = next.query().select(query).perform(env).try_vec().await?;
    assert_eq!(entities(&rows), tip, "inside its next transaction");
    Ok(())
}
