//! Values outside an attribute's listed domain are refused when the write
//! carries that descriptor, and remain readable when an older replica already
//! stored them. Run on the volatile and filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::InductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptConclusion, ConceptDescriptor, ConceptQuery,
    InductiveRule, Parameters, Relation, Term,
};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, CommitError};

fn status_over(pick: &str, listed: &[&str]) -> ConceptDescriptor {
    serde_json::from_value(serde_json::json!({
        "with": {
            "status": {
                "the": "task/status",
                "as": listed,
                "cardinality": "many",
                "pick": pick
            }
        }
    }))
    .expect("the listed status is well formed")
}

fn status(pick: &str) -> ConceptDescriptor {
    status_over(pick, &["suspended", "active"])
}

fn source(of: Entity, value: &str) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(
            "source/status"
                .parse::<CorpusRelation>()
                .expect("an attribute"),
        ),
        of,
        is: Value::String(value.into()),
        cause: None,
        cardinality: Some(Cardinality::Many),
    }
}

fn status_fact(of: Entity, value: &str) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(
            "task/status"
                .parse::<CorpusRelation>()
                .expect("an attribute"),
        ),
        of,
        is: Value::String(value.into()),
        cause: None,
        cardinality: Some(Cardinality::Many),
    }
}

fn deriving_status() -> Result<InductiveRule> {
    let descriptor: InductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "assert!": {
            "with": {
                "status": {
                    "the": "task/status",
                    "as": ["suspended", "active"],
                    "cardinality": "many"
                }
            }
        },
        "when": [{
            "assert": {
                "with": {
                    "source": {
                        "the": "source/status",
                        "as": "text:",
                        "cardinality": "many"
                    }
                }
            },
            "where": {
                "this": { "?": { "name": "this" } },
                "source": { "?": { "name": "status" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

async fn values<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    concept: ConceptDescriptor,
    entity: Entity,
) -> Result<Vec<Value>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::Constant(Value::Entity(entity)));
    terms.insert("status".into(), Term::var("status"));
    let rows: Vec<ConceptConclusion> = branch
        .query()
        .select(ConceptQuery {
            predicate: concept,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.source().value_of("status").cloned())
        .collect())
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let outside = Value::String("paused".into());

    let direct = repo.branch("direct").open().perform(session).await?;
    let entity = Entity::new()?;
    let statement = status("all")
        .edit(entity.clone())
        .with("status", "paused".to_string())
        .build()?;
    let refused = direct
        .transaction()
        .assert(statement)
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::UnlistedValue {
                attribute,
                entity: refused_entity,
                value,
                listed,
                rule: None,
            }) if attribute.to_string() == "task/status"
                && refused_entity == &entity
                && value == &outside
                && listed == &[
                    Value::String("suspended".into()),
                    Value::String("active".into()),
                ]
        ),
        "the direct write is refused by its listed descriptor: {refused:?}"
    );
    assert!(
        direct.revision().is_none(),
        "the refusal writes no revision"
    );
    assert!(
        values(&direct, session, status("all"), entity.clone())
            .await?
            .is_empty(),
        "the refusal writes no value"
    );

    let induced = repo.branch("induced").open().perform(session).await?;
    let rule = deriving_status()?;
    let rule_entity = rule.this();
    induced
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let before = induced.revision();
    let entity = Entity::new()?;
    let refused = induced
        .transaction()
        .assert(source(entity.clone(), "paused"))
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::UnlistedValue {
                attribute,
                entity: refused_entity,
                value,
                rule: Some(refused_rule),
                ..
            })
                if attribute.to_string() == "task/status"
                    && refused_entity == &entity
                    && value == &outside
                    && refused_rule == &rule_entity
        ),
        "the inductive head is refused by its listed descriptor: {refused:?}"
    );
    assert_eq!(
        induced.revision(),
        before,
        "the refusal advances no revision"
    );
    assert!(
        values(&induced, session, status("all"), entity.clone())
            .await?
            .is_empty(),
        "the refused head writes no value"
    );

    let legacy = repo.branch("legacy").open().perform(session).await?;
    let entity = Entity::new()?;
    legacy
        .transaction()
        .assert(status_fact(entity.clone(), "paused"))
        .assert(status_fact(entity.clone(), "active"))
        .commit()
        .publish()
        .perform(session)
        .await?;
    let unranked = values(&legacy, session, status("all"), entity.clone()).await?;
    assert_eq!(unranked.len(), 2);
    assert!(unranked.contains(&outside));
    assert!(unranked.contains(&Value::String("active".into())));
    assert_eq!(
        values(&legacy, session, status("max"), entity.clone()).await?,
        vec![Value::String("active".into())],
        "a ranked read keeps its old behavior: a listed value outranks the stored unlisted one"
    );

    let divergent = repo
        .branch("divergent-listings")
        .open()
        .perform(session)
        .await?;
    let entity = Entity::new()?;
    let accepted = status_over("all", &["suspended", "active", "paused"])
        .edit(entity.clone())
        .with("status", "paused".to_string())
        .build()?;
    divergent
        .transaction()
        .assert(accepted)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        values(&divergent, session, status("all"), entity.clone()).await?,
        vec![outside.clone()],
        "a narrower replica accepts a synced value that the writer's wider listing allowed"
    );
    assert_eq!(
        values(&divergent, session, status("max"), entity).await?,
        vec![outside],
        "the narrower replica reads the accepted value as unlisted when no listed value is present"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_unlisted_values_and_reads_legacy_ones_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// branch is kept in IndexedDB and OPFS, and the volatile run above pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_unlisted_values_and_reads_legacy_ones_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
