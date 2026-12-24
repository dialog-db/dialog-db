//! A read that asks which rule a fact came through (`by:`), over a
//! branch: a select binds the entity of the stored rule that deduced
//! each fact and answers no written one, a stored rule reads it as it
//! reads any term, and a subscription over such a read follows a commit.
//! Each scenario runs on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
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
const DEDUCED: &str = "probe.by/deduced";
/// What one rule copies.
const SOURCE: &str = "probe.by/source";
/// What the other rule copies.
const OTHER: &str = "probe.by/other";
/// Where a stored rule writes the rule each deduced fact came through.
const THROUGH: &str = "probe.by/through";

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

/// `DEDUCED(this) = value` for each `from(this) = value`.
fn copying(from: &str) -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "the": { "symbol:": from }, "cardinality": "many" },
            "where": { "of": variable("this"), "is": variable("value") }
        }],
        "deduce": [{
            "attribute": { "the": DEDUCED, "cardinality": "many" },
            "of": variable("this"),
            "is": variable("value")
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `THROUGH(this) = rule` for each fact of `DEDUCED` about `this` that
/// came through `rule`.
fn telling() -> Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "the": { "symbol:": DEDUCED }, "cardinality": "many" },
            "where": { "of": variable("this"), "is": { "?": {} }, "by": variable("rule") }
        }],
        "deduce": [{
            "attribute": { "the": THROUGH, "cardinality": "many" },
            "of": variable("this"),
            "is": variable("rule")
        }]
    }))?;
    Ok(descriptor.compile()?)
}

fn claim(the: &str, of: &Entity, is: &str) -> AttributeStatement {
    AttributeStatement {
        the: relation(the),
        of: of.clone(),
        is: text(is),
        cardinality: Some(Cardinality::Many),
    }
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    claims: Vec<AttributeStatement>,
    rules: &[&DeductiveRule],
) -> Result<()> {
    let mut transaction = branch.transaction();
    for claim in claims {
        transaction = transaction.assert(claim);
    }
    for rule in rules {
        transaction = transaction.assert(*rule);
    }
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

/// `(?this the ?value)` asking the rule as `by` says, its rows `this`,
/// `value` and `rule` where `by` is that variable.
fn asking(the: &str, by: Term<Entity>) -> Result<PremiseQuery> {
    let select: &[&str] = match by.name() {
        Some(_) => &["this", "value", "rule"],
        None => &["this", "value"],
    };
    let premise = AttributeQuery::new(
        Term::from(relation(the)),
        Term::<Entity>::var("this"),
        Term::var("value"),
        Term::blank(),
        Some(Cardinality::Many),
    )
    .with_by(by)
    .into();
    Ok(PremiseQuery::new(vec![premise], select.iter().copied())?.this("this")?)
}

/// Each row as `this value rule`, sorted.
fn spelled(rows: &[PremiseRow]) -> Vec<String> {
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            ["this", "value", "rule"]
                .iter()
                .filter_map(|name| match row.get(name)? {
                    Value::String(text) => Some(text.clone()),
                    Value::Entity(entity) => Some(entity.to_string()),
                    other => Some(format!("{other:?}")),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    spelled.sort();
    spelled
}

fn sorted(mut rows: Vec<String>) -> Vec<String> {
    rows.sort();
    rows
}

async fn selected<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    query: PremiseQuery,
) -> Result<Vec<String>> {
    let rows = branch
        .query()
        .select(query)
        .perform(session)
        .try_vec()
        .await?;
    Ok(spelled(&rows))
}

/// Two stored rules deduce into one relation and a third reads which of
/// them each fact came through. A select that binds the rule answers
/// each deduced fact with the stored rule's entity and no written fact;
/// one that names a rule answers that rule's facts; the third rule,
/// stored and read back, concludes the same entities; and a
/// subscription over the read follows a commit of a fact a rule reads.
async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let (a, b) = (entity("a"), entity("b"));
    let (first, second, telling) = (copying(SOURCE)?, copying(OTHER)?, telling()?);
    commit(
        &branch,
        session,
        vec![
            claim(SOURCE, &a, "one"),
            claim(OTHER, &a, "one"),
            claim(OTHER, &b, "two"),
            claim(DEDUCED, &b, "written"),
        ],
        &[&first, &second, &telling],
    )
    .await?;

    let expected = sorted(vec![
        format!("id:a one {}", first.this()),
        format!("id:a one {}", second.this()),
        format!("id:b two {}", second.this()),
    ]);
    assert_eq!(
        selected(&branch, session, asking(DEDUCED, Term::var("rule"))?).await?,
        expected,
        "each deduced fact, once for each rule, and no written one"
    );
    assert_eq!(
        selected(&branch, session, asking(DEDUCED, Term::from(first.this()))?).await?,
        ["id:a one"],
        "the facts of the rule named"
    );
    assert_eq!(
        selected(&branch, session, asking(THROUGH, Term::blank())?).await?,
        sorted(vec![
            format!("id:a {}", first.this()),
            format!("id:a {}", second.this()),
            format!("id:b {}", second.this()),
        ]),
        "a stored rule reads the rule each fact came through"
    );

    let mut subscription = branch.subscribe(asking(DEDUCED, Term::var("rule"))?);
    subscription.poll(session).await?.expect("the first poll");
    assert_eq!(spelled(subscription.results()), expected);
    commit(&branch, session, vec![claim(SOURCE, &b, "three")], &[]).await?;
    subscription.poll(session).await?;
    assert_eq!(
        spelled(subscription.results()),
        sorted(vec![
            format!("id:a one {}", first.this()),
            format!("id:a one {}", second.this()),
            format!("id:b three {}", first.this()),
            format!("id:b two {}", second.this()),
        ]),
        "a fact a rule reads was committed"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_rule_a_fact_came_through_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run
/// of `it_reads_the_rule_a_fact_came_through_on_a_volatile_branch` pins
/// the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_rule_a_fact_came_through_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
