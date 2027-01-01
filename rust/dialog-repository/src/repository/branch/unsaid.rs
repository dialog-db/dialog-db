//! What the tests of this module do with a rule no definition says.
//!
//! A rule is stored as its definition, and a definition has no words for some
//! of what a premise may ask: a claim's cause, a relation that is a variable, a
//! pick by the order an attribute lists its cases in, a field in each layer
//! that names no layer. An engine evaluates such a rule all the same where a
//! read lays it ([`laying`]), and no branch holds one ([`assert_never_held`]).
//!
//! A definition says that a rule needs a relation derived of a fold's own
//! relation alone, which [`folding`] makes.

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation, Statement as _};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::notation::fold;
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, Cardinality, DeductiveRule, InductiveRule, Premise, Term, TypeError,
};
use serde_json::json;

use super::session::QueryLayer;
use crate::helpers::arrive;
use crate::{Branch, CommitError, RuleError};

/// The rule `descriptor` is: with the definition it is stored as, or, where
/// none says it, one that only a read lays.
pub(super) fn compiled(descriptor: DeduceDescriptor) -> Result<DeductiveRule, TypeError> {
    match descriptor.clone().compile() {
        Err(TypeError::NoDefinition { .. }) => descriptor.compile_unstored(),
        compiled => compiled,
    }
}

/// `rule`, where no definition says it.
pub(super) fn unsaid(rule: &DeductiveRule) -> Option<&DeductiveRule> {
    rule.named_definition().is_none().then_some(rule)
}

/// `layer` with each of `rules` laid over it.
pub(super) fn laying<'a, 'r>(
    layer: QueryLayer<'a>,
    rules: impl IntoIterator<Item = &'r DeductiveRule>,
) -> QueryLayer<'a> {
    rules
        .into_iter()
        .fold(layer, |layer, rule| layer.with(rule))
}

/// A rule that counts the `from` of each entity, and the relation it concludes
/// the count in, which is named after the rule.
pub(super) fn folding(from: &str) -> Result<(DeductiveRule, String)> {
    let counting = |the: &str| -> Result<DeductiveRule> {
        let rule: DeduceDescriptor = serde_json::from_value(json!({
            "deduce": [{
                "attribute": { "the": the, "cardinality": "one" },
                "of": { "?": { "name": "this" } },
                "is": { "?": { "name": "counted" } },
                "fold": { "apply": "count" }
            }],
            "when": [{
                "assert": { "the": { "symbol:": from }, "cardinality": "many" },
                "where": {
                    "of": { "?": { "name": "this" } },
                    "is": { "?": { "name": "counted" } }
                }
            }]
        }))?;
        Ok(rule.compile()?)
    };
    let the = fold::name(&counting("dialog.n.f.a/count")?)
        .ok_or_else(|| anyhow::anyhow!("a count is a fold"))?;
    Ok((counting(&the)?, the))
}

/// The rules `branch` reports as no rule of this release.
pub(super) async fn invalid<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<BTreeSet<Entity>> {
    let read = AttributeQuery::new(
        Term::from(dialog_query::Relation::from(
            "dialog.rule/invalid".parse::<Relation>()?,
        )),
        Term::<Entity>::var("rule"),
        Term::<Any>::blank(),
        Term::blank(),
        Some(Cardinality::Many),
    );
    let query = PremiseQuery::new(vec![Premise::from(read)], ["rule"])?;
    let layer = branch.query();
    let rows = layer.select(query).perform(session).try_vec().await?;
    let rules = rows.iter().map(|row| match row.get("rule") {
        Some(dialog_corpus::Value::Entity(rule)) => Ok(rule.clone()),
        other => Err(anyhow::anyhow!("a report of no rule: {other:?}")),
    });
    rules.collect()
}

/// `rule`, which no definition says, is never held by `branch`: a commit of it
/// is refused and writes nothing, and the body a peer's older release stored of
/// it is set aside and reported, before an upgrade and after.
pub(super) async fn assert_never_held<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<()> {
    assert!(unsaid(rule).is_some(), "a definition says {}", rule.this());
    let mut body = Changes::new();
    rule.assert(&mut body);
    refused_and_set_aside(branch, session, &rule.this(), body).await
}

/// [`assert_never_held`] of a rule that writes.
pub(super) async fn assert_never_fires<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &InductiveRule,
) -> Result<()> {
    let mut body = Changes::new();
    rule.assert(&mut body);
    refused_and_set_aside(branch, session, &rule.this(), body).await
}

async fn refused_and_set_aside<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: &Entity,
    body: Changes,
) -> Result<()> {
    let before = branch.revision();
    let committed = branch
        .transaction()
        .assert(body.clone())
        .commit()
        .publish()
        .perform(session)
        .await;
    assert!(
        matches!(
            &committed,
            Err(CommitError::InvalidRule { rule: refused, reason: RuleError::IllTyped { reason } })
                if refused == rule && reason.contains("cannot be stored")
        ),
        "{rule}: {committed:?}"
    );
    assert_eq!(branch.revision(), before, "{rule}: nothing is written");

    let aside = invalid(branch, session).await?;
    assert!(!aside.contains(rule), "{rule}: it is not held yet");
    arrive(branch, session, body).await?;
    branch.refresh(session).await?;
    let mut expected = aside;
    expected.insert(rule.clone());
    assert_eq!(invalid(branch, session).await?, expected, "{rule}");
    let upgraded = branch.migrate().perform(session).await?.rules;
    assert!(upgraded.undecodable.contains(rule), "{rule}: {upgraded:?}");
    assert_eq!(
        invalid(branch, session).await?,
        expected,
        "{rule}: upgraded"
    );
    Ok(())
}
