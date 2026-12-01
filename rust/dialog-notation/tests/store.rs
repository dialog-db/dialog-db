//! What the notation reads through ([`dialog_notation::store`]), pinned
//! for each store the repository gives: a branch, a stack, and a
//! transaction of each.

#![allow(deprecated)]

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::Entity;
use dialog_notation::store::Read;
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_query::concept::descriptor::{ConceptConclusion, ConceptDescriptor};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{DeductiveRule, Parameters, Term, the};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;

type Operator = Peer<VolatileSpace, Session>;

/// A field over `the`, read as many.
fn field(the: &str) -> serde_json::Value {
    serde_json::json!({ "the": the, "cardinality": "many" })
}

/// `twin/deduced` concluded from `twin/source`.
fn copying() -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": field("twin/deduced") } },
        "when": [{
            "assert": { "with": { "value": field("twin/source") } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "value" } }
            }
        }]
    }))?;
    Ok(rule.compile()?)
}

/// Every entity's `twin/` `field`, as `this` and `value`.
fn of(field_name: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": { "value": field(field_name) }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

/// The entities of `rows`, sorted.
fn entities(rows: &[ConceptConclusion]) -> Vec<Entity> {
    let mut entities: Vec<Entity> = rows.iter().map(|row| row.entity().clone()).collect();
    entities.sort();
    entities
}

/// A branch with `twin/source` committed on one entity, and that entity.
async fn seeded() -> Result<(Operator, Branch, Entity)> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let source = Entity::new()?;
    branch
        .transaction()
        .assert(
            the!("twin/source")
                .of(source.clone())
                .is("hello".to_string()),
        )
        .commit()
        .publish()
        .perform(&session)
        .await?;
    Ok((session, branch, source))
}

/// `store` reads what is committed, derives through a rule laid over the
/// read, and keeps nothing of the rule: a read without it derives
/// nothing.
async fn reads_with_a_laid_rule<S: Read<Operator>>(
    store: &S,
    session: &Operator,
    source: &Entity,
) -> Result<()> {
    let rule = copying()?;
    let stored = store.read(of("twin/source")?, &[], session).await?.rows;
    assert_eq!(entities(&stored), vec![source.clone()]);
    let derived = store
        .read(of("twin/deduced")?, std::slice::from_ref(&rule), session)
        .await?
        .rows;
    assert_eq!(entities(&derived), vec![source.clone()]);
    let plain = store.read(of("twin/deduced")?, &[], session).await?.rows;
    assert!(
        plain.is_empty(),
        "a read without the rule derives nothing: {:?}",
        entities(&plain)
    );
    Ok(())
}

/// A branch, read as it stands.
#[dialog_common::test]
async fn it_reads_a_branch_with_a_rule_laid_over_the_read() -> Result<()> {
    let (session, branch, source) = seeded().await?;
    reads_with_a_laid_rule(&branch, &session, &source).await
}

/// A stack, read through its primary.
#[dialog_common::test]
async fn it_reads_a_stack_with_a_rule_laid_over_the_read() -> Result<()> {
    let (session, branch, source) = seeded().await?;
    let stack = branch.stack().perform(&session).await?;
    reads_with_a_laid_rule(&stack, &session, &source).await
}

/// A transaction on a branch reads what it stages beside what is
/// committed, and the branch does not see what is only staged.
#[dialog_common::test]
async fn it_reads_a_transaction_with_what_it_stages() -> Result<()> {
    let (session, branch, source) = seeded().await?;
    let staged = Entity::new()?;
    let transaction = branch.transaction().assert(
        the!("twin/source")
            .of(staged.clone())
            .is("world".to_string()),
    );
    let mut both = vec![source.clone(), staged.clone()];
    both.sort();
    let read = transaction
        .read(of("twin/source")?, &[], &session)
        .await?
        .rows;
    assert_eq!(entities(&read), both);
    let derived = transaction
        .read(of("twin/deduced")?, &[copying()?], &session)
        .await?
        .rows;
    assert_eq!(entities(&derived), both);
    let committed = branch.read(of("twin/source")?, &[], &session).await?.rows;
    assert_eq!(entities(&committed), vec![source]);
    Ok(())
}

/// A transaction through a stack reads what it stages beside what is
/// committed.
#[dialog_common::test]
async fn it_reads_a_stack_transaction_with_what_it_stages() -> Result<()> {
    let (session, branch, source) = seeded().await?;
    let stack = branch.stack().perform(&session).await?;
    let staged = Entity::new()?;
    let transaction = stack.transaction().assert(
        the!("twin/source")
            .of(staged.clone())
            .is("world".to_string()),
    );
    let mut both = vec![source, staged];
    both.sort();
    let read = transaction
        .read(of("twin/source")?, &[], &session)
        .await?
        .rows;
    assert_eq!(entities(&read), both);
    let derived = transaction
        .read(of("twin/deduced")?, &[copying()?], &session)
        .await?
        .rows;
    assert_eq!(entities(&derived), both);
    Ok(())
}
