//! A rule whose attribute premise binds both a claim's `cause` and the
//! layer it came from (`in`).
//!
//! Facts carry no cause, and the premise's `cause` term stays only so a
//! rule stored with one reads back as it was stored: it binds 32 zero
//! bytes for every claim. Such a rule compiles, its body reads back as
//! the rule under its identity, it installs under that identity with
//! that body, and, installed, it derives one row for a claim in the
//! primary and one for a claim in a layer, the cause it concludes being
//! the zero bytes. Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Fact, Relation as CorpusRelation, Selector, Value};
use dialog_corpus::{Statement as _, selector::Constrained};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptQuery, DeductiveRule, Parameters, Relation, Term,
};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::rules::source_attr;
use crate::{Repository, Stack};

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
    Ok(rule.compile()?)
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

/// The bodies stored under `rule`, from the branch loaded afresh.
async fn sources<S: PeerSpace>(
    repo: &Repository<dialog_credentials::Credential>,
    session: &Peer<S, Session>,
    rule: &Entity,
) -> Result<Vec<Value>> {
    let branch = repo.branch("main").load().perform(session).await?;
    let selector: Selector<Constrained> = Selector::new().of(rule.clone()).the(source_attr());
    let facts: Vec<Fact> = branch
        .claims()
        .select(selector)
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

/// Each row the rules installed on `stack` derive for the conclusion of
/// `rule`: the thing, what it saw and the cause concluded for it, in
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
    let stored = DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)?;
    assert!(
        stored.stored_as(&rule.this()),
        "the body reads back as the rule under its identity"
    );

    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(&rule)
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        sources(&repo, session, &rule.this()).await?,
        vec![Value::Bytes(rule.encode())],
        "installed under its identity with the body it encodes"
    );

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
async fn it_installs_and_derives_a_rule_binding_a_cause_and_a_layer_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    cause_and_layer_scenario(&session, &peer).await
}

/// Native only: the filesystem provider is not built for the web, where
/// `it_installs_and_derives_a_rule_binding_a_cause_and_a_layer_on_a_volatile_branch`
/// pins the same scenario.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_installs_and_derives_a_rule_binding_a_cause_and_a_layer_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    cause_and_layer_scenario(&session, &peer).await
}
