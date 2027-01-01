//! A rule whose attribute premise binds both a claim's `cause` and the
//! layer it came from (`in`).
//!
//! Facts carry no cause, and the premise's `cause` term stays only so a
//! rule stored with one reads back as it was stored: it binds 32 zero
//! bytes for every claim. No definition says such a rule, so a branch
//! refuses it, and sets aside and reports the body an earlier release
//! stored of it. That body reads back as the rule under its identity, and,
//! laid over a read, the rule derives one row for a claim in the primary and
//! one for a claim in a layer, the cause it concludes being the zero bytes.
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptQuery, DeductiveRule, Parameters, Relation, Term,
    TypeError,
};

use super::unsaid::assert_never_held;
use crate::Stack;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;

/// A rule concluding what `this` pings, and the cause it read, from a read
/// of `cmd/ping` binding the claim's cause to `?cause` and its layer to
/// `?layer`, which nothing else reads.
fn ping_with_cause_in_any_layer() -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": {
            "seen": { "the": "log/seen", "as": "entity:" },
            "cause": { "the": "log/cause", "as": "bytes:" }
        } },
        "when": [{
            "assert": { "the": { "symbol:": "cmd/ping" }, "cardinality": "many" },
            "where": {
                "of": { "?": { "name": "this" } },
                "is": { "?": { "name": "seen" } },
                "cause": { "?": { "name": "cause" } },
                "in": { "?": { "name": "layer" } }
            }
        }]
    }))?;
    let refused = rule.clone().compile();
    assert!(
        matches!(&refused, Err(TypeError::NoDefinition { rule, .. }) if rule.contains("log/cause")),
        "{refused:?}"
    );
    Ok(rule.compile_unstored()?)
}

/// The claim that `of` pings `is`.
fn ping(of: &Entity, is: &Entity) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: Relation::from("cmd/ping".parse::<CorpusRelation>()?),
        of: of.clone(),
        is: Value::Entity(is.clone()),
        cardinality: Some(Cardinality::Many),
    })
}

/// Each row `rule` derives, laid over `stack`: the thing, what it saw and the cause concluded for it, in
/// order. Every row is kept, so a row derived twice shows twice.
async fn derived<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    rule: &DeductiveRule,
) -> Result<Vec<(Entity, Entity, Vec<u8>)>> {
    let mut terms = Parameters::new();
    for name in ["this", "seen", "cause"] {
        terms.insert(name.into(), Term::var(name));
    }
    let rows = stack
        .query()
        .with(rule)
        .select(ConceptQuery {
            predicate: rule.conclusion().clone(),
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut derived = rows
        .iter()
        .map(|row| {
            Ok((
                row.entity().clone(),
                row.get::<Entity>("seen")?,
                row.get::<Vec<u8>>("cause")?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    derived.sort();
    Ok(derived)
}

async fn cause_and_layer_scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let rule = ping_with_cause_in_any_layer()?;
    let stored = DeductiveRule::read_unstored(&rule.encode())
        .ok_or_else(|| anyhow::anyhow!("the body holds no rule"))?;
    assert!(
        stored.stored_as(&rule.this()),
        "the body reads back as the rule under its identity"
    );

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    assert_never_held(&branch, session, &rule).await?;

    let stack = branch.stack().perform(session).await?;
    let signal = Entity::new()?;
    let (primary, layered) = (Entity::new()?, Entity::new()?);
    stack
        .transaction()
        .assert(ping(&primary, &signal)?)
        .assert(ping(&layered, &signal)?.at(crate::session_layer()))
        .commit()
        .publish()
        .perform(session)
        .await?;

    let mut expected = vec![
        (primary, signal.clone(), vec![0; 32]),
        (layered, signal, vec![0; 32]),
    ];
    expected.sort();
    assert_eq!(
        derived(&stack, session, &rule).await?,
        expected,
        "one row per claim, the primary's and the layer's alike, each concluding the zero cause"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_lays_and_holds_no_rule_binding_a_cause_and_a_layer_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    cause_and_layer_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_lays_and_holds_no_rule_binding_a_cause_and_a_layer_on_a_volatile_branch`
/// pins the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_lays_and_holds_no_rule_binding_a_cause_and_a_layer_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    cause_and_layer_scenario(&session, &peer).await
}
