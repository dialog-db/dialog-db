//! A subscription with a rule laid over it, pinned as tests.
//!
//! A rule laid over a subscription ([`Subscription::with`]) is read by
//! every evaluation of that subscription, as a rule laid over one query
//! ([`QueryLayer::with`](crate::QueryLayer::with)) is by that query, and
//! by nothing else: it is not committed, not written to the session
//! overlay, and a subscription that does not lay it does not see it. On
//! the volatile and the filesystem providers.
//!
//! [`Subscription::with`]: crate::Subscription::with

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeMap;

use anyhow::Result;
use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::descriptor::{ConceptConclusion, ConceptDescriptor};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::reduce::{Aggregator, Reduce, ReduceEntry};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, Conclusion as _, DeductiveRule, Fold, FoldConclusion, MapPattern, Parameters,
    QueryHash, Term, the,
};

use crate::Branch;
use crate::helpers::test_repo;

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

/// Every entity's `twin/deduced`, as `this` and `value`.
fn deduced() -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": { "value": field("twin/deduced") }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

/// A count of each entity's `twin/deduced`, grouped by the entities that
/// hold a `twin/source`.
fn counted() -> Result<Fold<AttributeQuery, ConceptQuery>> {
    let groups = AttributeQuery::new(
        Term::from(the!("twin/source")),
        Term::<Entity>::var("this"),
        Term::<Any>::var("source"),
        Term::var("cause"),
        None,
    );
    Ok(Fold::new(
        groups,
        deduced()?,
        Reduce::new(
            vec!["this".into()],
            vec![ReduceEntry::new(
                "count",
                Aggregator::Count,
                Term::var("value"),
            )],
        ),
    ))
}

/// The entities of `rows`, sorted.
fn entities(rows: &[ConceptConclusion]) -> Vec<Entity> {
    let mut entities: Vec<Entity> = rows.iter().map(|row| row.entity().clone()).collect();
    entities.sort();
    entities
}

/// Each group's count in `rows`.
fn counts<'a>(rows: impl IntoIterator<Item = &'a FoldConclusion>) -> BTreeMap<Entity, Value> {
    rows.into_iter()
        .filter_map(|row| Some((row.this().clone(), row.get("count")?.clone())))
        .collect()
}

/// Commits `twin/source` of `of` holding `is`.
async fn source<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &Entity,
    is: &str,
) -> Result<()> {
    branch
        .transaction()
        .assert(the!("twin/source").of(of.clone()).is(is.to_string()))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// A subscription with the rule laid derives through it; its delta
/// arrives when a fact the rule reads lands; and the rule is held
/// nowhere else: the session overlay does not move, and a subscription
/// and a query without it derive nothing.
async fn derives_through_a_laid_rule<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let first = Entity::new()?;
    source(&branch, session, &first, "hello").await?;
    let overlay = branch.overlay().revision().sequence;

    let mut laid = branch.subscribe(deduced()?).with(copying()?);
    let delta = laid.poll(session).await?.expect("the first poll evaluates");
    assert_eq!(entities(&delta.asserted), vec![first.clone()]);

    let second = Entity::new()?;
    source(&branch, session, &second, "world").await?;
    let delta = laid
        .poll(session)
        .await?
        .expect("a fact the rule reads landed");
    assert_eq!(entities(&delta.asserted), vec![second.clone()]);
    assert!(delta.retracted.is_empty(), "{:?}", delta.retracted);

    assert_eq!(
        branch.overlay().revision().sequence,
        overlay,
        "laying a rule over a subscription writes nothing to the session overlay"
    );
    let mut plain = branch.subscribe(deduced()?);
    let delta = plain
        .poll(session)
        .await?
        .expect("the first poll evaluates");
    assert!(
        delta.asserted.is_empty(),
        "a subscription without the rule derives nothing: {:?}",
        entities(&delta.asserted)
    );
    let queried = branch
        .query()
        .select(deduced()?)
        .perform(session)
        .try_vec()
        .await?;
    assert!(
        queried.is_empty(),
        "a query without the rule derives nothing: {:?}",
        entities(&queried)
    );
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_derives_through_a_rule_laid_over_a_subscription_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    derives_through_a_laid_rule(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_derives_through_a_rule_laid_over_a_subscription_on_a_volatile_branch`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_derives_through_a_rule_laid_over_a_subscription_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;

    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    derives_through_a_laid_rule(&session, &peer).await
}

/// A fold subscription with the rule laid folds what it derives, and its
/// delta arrives when a fact the rule reads lands; without the rule the
/// same fold counts nothing.
async fn folds_through_a_laid_rule<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let first = Entity::new()?;
    source(&branch, session, &first, "hello").await?;

    let mut laid = branch.subscribe_fold(counted()?).with(copying()?);
    let delta = laid.poll(session).await?.expect("the first poll evaluates");
    assert_eq!(
        counts(&delta.asserted),
        BTreeMap::from([(first.clone(), Value::UnsignedInt(1))])
    );

    let second = Entity::new()?;
    source(&branch, session, &second, "world").await?;
    let delta = laid
        .poll(session)
        .await?
        .expect("a fact the rule reads landed");
    assert_eq!(
        counts(&delta.asserted),
        BTreeMap::from([(second.clone(), Value::UnsignedInt(1))])
    );

    let mut plain = branch.subscribe_fold(counted()?);
    let delta = plain
        .poll(session)
        .await?
        .expect("the first poll evaluates");
    assert_eq!(
        counts(&delta.asserted),
        BTreeMap::from([
            (first, Value::UnsignedInt(0)),
            (second, Value::UnsignedInt(0)),
        ]),
        "a fold without the rule counts nothing derived"
    );
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_folds_through_a_rule_laid_over_a_fold_subscription_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    folds_through_a_laid_rule(&session, &peer).await
}

/// On the filesystem provider. Native only, as
/// `it_derives_through_a_rule_laid_over_a_subscription_on_a_filesystem_branch`
/// is; the web run of the volatile test pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_folds_through_a_rule_laid_over_a_fold_subscription_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;

    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    folds_through_a_laid_rule(&session, &peer).await
}

/// Each entity that holds a `twin/source`, with the record of its
/// count of `twin/deduced` collected: two levels, the inner one
/// [`counted`] projected, the outer one collecting it.
fn nested() -> Result<Fold<AttributeQuery, Fold<AttributeQuery, ConceptQuery>>> {
    let text = |s: &str| Value::String(s.into());
    let records = counted()?.with_projection(
        "record",
        MapPattern::new([
            (text("id"), Term::var("this").into()),
            (text("count"), Term::var("count").into()),
        ])?,
    )?;
    Ok(Fold::new(
        AttributeQuery::new(
            Term::from(the!("twin/source")),
            Term::<Entity>::var("this"),
            Term::<Any>::blank(),
            Term::blank(),
            None,
        ),
        records,
        Reduce::new(
            vec!["this".into()],
            vec![ReduceEntry::new(
                "records",
                Aggregator::Distinct,
                Term::var("record"),
            )],
        ),
    ))
}

/// Each outer row's inner count, from the record it collects.
fn nested_counts<'a>(
    rows: impl IntoIterator<Item = &'a FoldConclusion>,
) -> Result<BTreeMap<Entity, Value>> {
    let text = |s: &str| Value::String(s.into());
    let mut counts = BTreeMap::new();
    for row in rows {
        let Some(Value::Composite(records)) = row.get("records") else {
            anyhow::bail!("an outer row collects its records: {row:?}");
        };
        for record in records.items() {
            let Value::Composite(record) = record else {
                anyhow::bail!("a record is a composite");
            };
            let count = record
                .first(&text("count"))
                .ok_or_else(|| anyhow::anyhow!("a record has a count"))?;
            counts.insert(row.this().clone(), count);
        }
    }
    Ok(counts)
}

/// A nested fold's subscription with the rule laid derives through it
/// at its inner level, whose inputs only the rule concludes, and a
/// commit of a fact the rule reads arrives as its delta; without the
/// rule the inner level counts nothing derived.
async fn nests_through_a_laid_rule<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let first = Entity::new()?;
    source(&branch, session, &first, "hello").await?;
    let overlay = branch.overlay().revision().sequence;

    let mut laid = branch.subscribe_nested_fold(nested()?).with(copying()?);
    let delta = laid.poll(session).await?.expect("the first poll evaluates");
    assert_eq!(
        nested_counts(&delta.asserted)?,
        BTreeMap::from([(first.clone(), Value::UnsignedInt(1))])
    );

    let second = Entity::new()?;
    source(&branch, session, &second, "world").await?;
    let delta = laid
        .poll(session)
        .await?
        .expect("a fact the rule reads landed");
    assert_eq!(
        nested_counts(&delta.asserted)?,
        BTreeMap::from([(second.clone(), Value::UnsignedInt(1))])
    );
    assert_eq!(
        branch.overlay().revision().sequence,
        overlay,
        "laying a rule over a nested fold writes nothing to the session overlay"
    );

    let mut plain = branch.subscribe_nested_fold(nested()?);
    let delta = plain
        .poll(session)
        .await?
        .expect("the first poll evaluates");
    assert_eq!(
        nested_counts(&delta.asserted)?,
        BTreeMap::from([
            (first, Value::UnsignedInt(0)),
            (second, Value::UnsignedInt(0)),
        ]),
        "a nested fold without the rule counts nothing derived"
    );
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_derives_through_a_rule_laid_over_a_nested_fold_at_its_inner_level_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    nests_through_a_laid_rule(&session, &peer).await
}

/// On the filesystem provider. Native only, as
/// `it_derives_through_a_rule_laid_over_a_subscription_on_a_filesystem_branch`
/// is; the web run of the volatile test pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_derives_through_a_rule_laid_over_a_nested_fold_at_its_inner_level_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    use crate::helpers::filesystem_session_with_peer;

    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    nests_through_a_laid_rule(&session, &peer).await
}

/// A stack's subscription with the rule laid derives through it, and a
/// commit to its primary of a fact the rule reads arrives as its delta.
#[dialog_common::test]
async fn it_derives_through_a_rule_laid_over_a_stack_subscription() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let first = Entity::new()?;
    source(&branch, &session, &first, "hello").await?;
    let stack = branch.stack().perform(&session).await?;

    let mut laid = stack.subscription(deduced()?).with(copying()?);
    let delta = laid
        .poll(&session)
        .await?
        .expect("the first poll evaluates");
    assert_eq!(entities(&delta.asserted), vec![first.clone()]);

    let second = Entity::new()?;
    source(&branch, &session, &second, "world").await?;
    let delta = laid
        .poll(&session)
        .await?
        .expect("a fact the rule reads landed");
    assert_eq!(entities(&delta.asserted), vec![second]);

    let mut plain = stack.subscription(deduced()?);
    let delta = plain
        .poll(&session)
        .await?
        .expect("the first poll evaluates");
    assert!(
        delta.asserted.is_empty(),
        "a stack subscription without the rule derives nothing"
    );
    Ok(())
}

/// A rule laid after a subscription has polled is not maintained from
/// what was kept without it: the next poll answers exactly the rows the
/// rule adds, and a later commit is maintained with the rule.
#[dialog_common::test]
async fn it_answers_what_a_rule_laid_after_a_poll_adds() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let first = Entity::new()?;
    source(&branch, &session, &first, "hello").await?;

    let mut subscription = branch.subscribe(deduced()?);
    let delta = subscription
        .poll(&session)
        .await?
        .expect("the first poll evaluates");
    assert!(
        delta.asserted.is_empty(),
        "nothing derived without the rule"
    );

    let mut subscription = subscription.with(copying()?);
    let delta = subscription
        .poll(&session)
        .await?
        .expect("laying a rule changes the answer");
    assert_eq!(entities(&delta.asserted), vec![first.clone()]);
    assert!(delta.retracted.is_empty(), "{:?}", delta.retracted);

    let second = Entity::new()?;
    source(&branch, &session, &second, "world").await?;
    let delta = subscription
        .poll(&session)
        .await?
        .expect("a fact the rule reads landed");
    assert_eq!(entities(&delta.asserted), vec![second]);
    assert!(delta.retracted.is_empty(), "{:?}", delta.retracted);
    Ok(())
}

/// The same for a fold subscription: a rule laid after a poll moves each
/// group's count from what it was without the rule to what it is with it.
#[dialog_common::test]
async fn it_answers_what_a_rule_laid_over_a_fold_after_a_poll_changes() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let first = Entity::new()?;
    source(&branch, &session, &first, "hello").await?;

    let mut fold = branch.subscribe_fold(counted()?);
    let delta = fold
        .poll(&session)
        .await?
        .expect("the first poll evaluates");
    assert_eq!(
        counts(&delta.asserted),
        BTreeMap::from([(first.clone(), Value::UnsignedInt(0))])
    );

    let mut fold = fold.with(copying()?);
    let delta = fold
        .poll(&session)
        .await?
        .expect("laying a rule changes the count");
    assert_eq!(
        counts(&delta.retracted),
        BTreeMap::from([(first.clone(), Value::UnsignedInt(0))])
    );
    assert_eq!(
        counts(&delta.asserted),
        BTreeMap::from([(first, Value::UnsignedInt(1))])
    );
    Ok(())
}

/// The same through every level of a nested fold: a rule laid after a
/// poll moves the inner level's count, and the outer record with it.
#[dialog_common::test]
async fn it_answers_what_a_rule_laid_over_a_nested_fold_after_a_poll_changes() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let first = Entity::new()?;
    source(&branch, &session, &first, "hello").await?;

    let mut nested_fold = branch.subscribe_nested_fold(nested()?);
    let delta = nested_fold
        .poll(&session)
        .await?
        .expect("the first poll evaluates");
    assert_eq!(
        nested_counts(&delta.asserted)?,
        BTreeMap::from([(first.clone(), Value::UnsignedInt(0))])
    );

    let mut nested_fold = nested_fold.with(copying()?);
    let delta = nested_fold
        .poll(&session)
        .await?
        .expect("laying a rule changes the inner count");
    assert_eq!(
        nested_counts(&delta.retracted)?,
        BTreeMap::from([(first.clone(), Value::UnsignedInt(0))])
    );
    assert_eq!(
        nested_counts(&delta.asserted)?,
        BTreeMap::from([(first, Value::UnsignedInt(1))])
    );
    Ok(())
}

/// A subscription is identified by its query and what is laid over it:
/// with nothing laid, by its query's hash, as the shared stack
/// subscription names it; with a rule laid, by another identity, the
/// same for the same rule laid.
#[dialog_common::test]
async fn it_identifies_a_subscription_by_its_query_and_what_is_laid() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let bare = branch.subscribe(deduced()?);
    let laid = branch.subscribe(deduced()?).with(copying()?);
    let again = branch.subscribe(deduced()?).with(copying()?);
    assert!(bare.identity().is_some());
    assert_eq!(bare.identity(), QueryHash::of(&deduced()?));
    assert_ne!(bare.identity(), laid.identity());
    assert_eq!(laid.identity(), again.identity());
    Ok(())
}

/// `twin/other` concluded from `twin/source`: a second rule to lay.
fn othering() -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": field("twin/other") } },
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

/// What is laid is a set: its identity does not depend on the order it
/// was laid in, nor on a statement laid twice. Two claims of one entity's
/// one attribute, which a batch keeps in the order they were made, laid
/// in either order, are one identity; so are two rules.
#[dialog_common::test]
async fn it_identifies_what_is_laid_whatever_order_it_was_laid_in() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let one = Entity::new()?;
    let claim = |is: &str| the!("twin/source").of(one.clone()).is(is.to_string());
    let forth = branch
        .subscribe(deduced()?)
        .with(claim("a"))
        .with(claim("b"));
    let back = branch
        .subscribe(deduced()?)
        .with(claim("b"))
        .with(claim("a"));
    assert!(forth.identity().is_some());
    assert_eq!(forth.identity(), back.identity());

    let rules = branch
        .subscribe(deduced()?)
        .with(copying()?)
        .with(othering()?);
    let reversed = branch
        .subscribe(deduced()?)
        .with(othering()?)
        .with(copying()?);
    let twice = branch
        .subscribe(deduced()?)
        .with(copying()?)
        .with(othering()?)
        .with(copying()?);
    assert_eq!(rules.identity(), reversed.identity());
    assert_eq!(rules.identity(), twice.identity());
    assert_ne!(
        rules.identity(),
        branch.subscribe(deduced()?).with(copying()?).identity()
    );
    Ok(())
}
