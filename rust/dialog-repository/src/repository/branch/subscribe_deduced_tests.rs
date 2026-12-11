//! A subscription over an attribute premise reading a relation a stored
//! rule deduces is maintained through that rule, as a read of the
//! relation's concept is: a commit of a fact the rule reads, of the
//! entity it deduces about or of another one its body joins, moves the
//! subscription's rows. Each scenario runs on the volatile and the
//! filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{PremiseQuery, PremiseRow};
use dialog_query::rule::DeduceDescriptor;
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, DeductiveRule, Relation, Term,
};
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;

/// What the rules deduce.
const DEDUCED: &str = "probe.subscribe/deduced";
/// What the copying rule reads of the entity it deduces about.
const SOURCE: &str = "probe.subscribe/source";
/// The other entity the joining rule reads through.
const LINK: &str = "probe.subscribe/link";
/// What the joining rule reads of that other entity.
const NAME: &str = "probe.subscribe/name";

fn relation(the: &str) -> Relation {
    Relation::from(the.parse::<CorpusRelation>().expect("a relation"))
}

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn entity(name: &str) -> Entity {
    format!("id:{name}").parse().expect("an entity")
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

/// `(the ?of ?is)` as an attribute premise.
fn read(the: &str, of: &str, is: &str) -> Json {
    json!({
        "assert": { "the": { "symbol:": the }, "cardinality": "one" },
        "where": { "of": variable(of), "is": variable(is) }
    })
}

/// `DEDUCED(this) = value` for each premise set `when`.
fn deducing(when: Vec<Json>) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "deduce": [{
            "attribute": { "the": DEDUCED, "cardinality": "one" },
            "of": variable("this"),
            "is": variable("value")
        }],
        "when": when
    }))?;
    Ok(descriptor.compile()?)
}

fn claim(the: &str, of: &Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: relation(the),
        of: of.clone(),
        is,
        cause: None,
        cardinality: Some(Cardinality::One),
    }
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    claims: Vec<AttributeStatement>,
    rules: Vec<DeductiveRule>,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for claim in claims {
        transaction = transaction.assert(claim);
    }
    for rule in &rules {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// `(?this DEDUCED ?value)` read as an attribute premise.
fn deduced() -> Result<PremiseQuery> {
    let premise = AttributeQuery::new(
        Term::from(relation(DEDUCED)),
        Term::<Entity>::var("this"),
        Term::var("value"),
        Term::blank(),
        Some(Cardinality::One),
    )
    .into();
    Ok(PremiseQuery::new(vec![premise], ["this", "value"])?.this("this")?)
}

fn rows(rows: &[PremiseRow]) -> Vec<(Entity, Value)> {
    let mut rows: Vec<(Entity, Value)> = rows
        .iter()
        .filter_map(|row| Some((row.entity()?.clone(), row.get("value")?.clone())))
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

/// Two rules deduce into one relation: one copies a fact of the entity
/// it deduces about, the other reads the name of another entity it
/// links to. Changing the copied fact, the linked name, and the link
/// each moves the subscription's rows, maintained and never evaluated
/// again whole.
async fn maintains<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (copied, linked, target, other) = (
        entity("copied"),
        entity("linked"),
        entity("target"),
        entity("other"),
    );
    commit(
        &branch,
        session,
        vec![
            claim(SOURCE, &copied, text("one")),
            claim(LINK, &linked, Value::Entity(target.clone())),
            claim(NAME, &target, text("Target")),
            claim(NAME, &other, text("Other")),
        ],
        vec![
            deducing(vec![read(SOURCE, "this", "value")])?,
            deducing(vec![read(LINK, "this", "to"), read(NAME, "to", "value")])?,
        ],
    )
    .await?;

    let mut subscription = branch.subscribe(deduced()?);
    subscription.poll(session).await?.expect("the first poll");
    assert_eq!(
        rows(subscription.results()),
        vec![
            (copied.clone(), text("one")),
            (linked.clone(), text("Target"))
        ]
    );

    commit(
        &branch,
        session,
        vec![claim(SOURCE, &copied, text("two"))],
        vec![],
    )
    .await?;
    subscription.poll(session).await?;
    assert_eq!(
        rows(subscription.results()),
        vec![
            (copied.clone(), text("two")),
            (linked.clone(), text("Target"))
        ],
        "a copied fact changed"
    );

    commit(
        &branch,
        session,
        vec![claim(NAME, &target, text("Renamed"))],
        vec![],
    )
    .await?;
    subscription.poll(session).await?;
    assert_eq!(
        rows(subscription.results()),
        vec![
            (copied.clone(), text("two")),
            (linked.clone(), text("Renamed"))
        ],
        "the name of a linked entity changed"
    );

    commit(
        &branch,
        session,
        vec![claim(LINK, &linked, Value::Entity(other.clone()))],
        vec![],
    )
    .await?;
    subscription.poll(session).await?;
    assert_eq!(
        rows(subscription.results()),
        vec![(copied, text("two")), (linked, text("Other"))],
        "the link moved"
    );
    assert_eq!(subscription.recomputes(), 1, "never evaluated again whole");
    Ok(())
}

#[dialog_common::test]
async fn it_maintains_an_attribute_read_of_a_deduced_relation_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    maintains(&session, &peer).await
}

/// Native only: see
/// `it_maintains_an_attribute_read_of_a_deduced_relation_on_a_volatile_branch`
/// for the web run.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_maintains_an_attribute_read_of_a_deduced_relation_on_a_filesystem_branch() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    maintains(&session, &peer).await
}
