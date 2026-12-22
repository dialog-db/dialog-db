//! A subscription over reads that match by number, pinned as tests: what a
//! change adds and takes away is what the query, asked anew, says.
//!
//! A peer may store a number under a claim of another type, a `1.5` under
//! `natural`, which reads it as `1`. A change to such a fact reaches the
//! rows the read of it gives, not those of the number stored.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::attribute::{AttributeStatement, Relation};
use dialog_query::concept::descriptor::{ConceptConclusion, ConceptDescriptor};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{Conclusion as _, DeductiveRule, Parameters, Term, the};

use crate::helpers::test_repo;

/// A read of `the` as `declared`, of `this` holding `value`.
fn premise(the: &str, declared: &str, this: &str, value: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "assert": { "with": { "value": {
            "the": the, "as": declared, "cardinality": "many"
        } } },
        "where": { "this": { "?": { "name": this } }, "value": value }
    })
}

fn variable(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

/// `the` of `this`, declared `declared`, concluded as `value` from `when`.
fn rule(the: &str, declared: &str, when: Vec<serde_json::Value>) -> Result<DeductiveRule> {
    let rule: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "value": {
            "the": the, "as": declared, "cardinality": "many"
        } } },
        "when": when
    }))?;
    Ok(rule.compile()?)
}

/// Every entity's `the`, declared `declared`.
fn select(the: &str, declared: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({
        "with": { "value": { "the": the, "as": declared, "cardinality": "many" } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    Ok(ConceptQuery { predicate, terms })
}

fn entities(rows: &[ConceptConclusion]) -> BTreeSet<Entity> {
    rows.iter().map(|row| row.entity().clone()).collect()
}

fn fact(the: &Relation, of: &Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: the.clone(),
        of: of.clone(),
        is,
        cardinality: None,
    }
}

/// Subscribes to `query` with `rule` laid, then stores and takes back each
/// of `changes` in turn: after each, what the deltas add up to is what the
/// query answers, and the change moved it where `moves` says so.
async fn follows(
    rule: DeductiveRule,
    query: ConceptQuery,
    held: Vec<AttributeStatement>,
    change: AttributeStatement,
    found: &Entity,
) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for fact in held {
        transaction = transaction.assert(fact);
    }
    transaction.commit().publish().perform(&operator).await?;

    let mut laid = branch.subscribe(query.clone()).with(rule.clone());
    let delta = laid
        .poll(&operator)
        .await?
        .expect("the first poll evaluates");
    let mut standing = entities(&delta.asserted);
    assert!(!standing.contains(found), "nothing holds the number yet");

    for present in [true, false, true] {
        let transaction = branch.transaction();
        let transaction = match present {
            true => transaction.assert(change.clone()),
            false => transaction.retract(change.clone()),
        };
        transaction.commit().publish().perform(&operator).await?;
        if let Some(delta) = laid.poll(&operator).await? {
            for gone in entities(&delta.retracted) {
                standing.remove(&gone);
            }
            standing.extend(entities(&delta.asserted));
        }
        let asked = branch
            .query()
            .with(rule.clone())
            .select(query.clone())
            .perform(&operator)
            .try_vec()
            .await?;
        assert_eq!(entities(&asked).contains(found), present, "asked anew");
        assert_eq!(standing, entities(&asked), "present: {present}");
    }
    Ok(())
}

/// A join of a `float` and a `natural` read, over a `1.5` that comes and
/// goes under the `natural` one.
#[dialog_common::test]
async fn it_follows_a_number_another_read_joins_as_its_type_reads_it() -> Result<()> {
    let (left, right) = (Entity::new()?, Entity::new()?);
    for reversed in [false, true] {
        let mut when = vec![
            premise("left/value", "float:", "this", variable("value")),
            premise("right/value", "natural:", "other", variable("value")),
        ];
        if reversed {
            when.reverse();
        }
        follows(
            rule("joined/value", "float:", when)?,
            select("joined/value", "float:")?,
            vec![fact(&the!("left/value"), &left, Value::UnsignedInt(1))],
            fact(&the!("right/value"), &right, Value::Float(1.5)),
            &left,
        )
        .await?;
    }
    Ok(())
}

/// A number written out as the float `1.0`, over a natural `1`.
#[dialog_common::test]
async fn it_follows_a_number_written_out_whatever_type_spells_it() -> Result<()> {
    let of = Entity::new()?;
    let one = serde_json::json!(1.0);
    let when = vec![
        premise("right/value", "natural:", "this", one),
        premise("left/value", "float:", "this", variable("value")),
    ];
    follows(
        rule("joined/value", "float:", when)?,
        select("joined/value", "float:")?,
        vec![fact(&the!("left/value"), &of, Value::UnsignedInt(7))],
        fact(&the!("right/value"), &of, Value::UnsignedInt(1)),
        &of,
    )
    .await
}

/// A relation that derives itself, a chain of entities each holding what
/// the next does, over a `1.5` stored under its `natural` claim.
#[dialog_common::test]
async fn it_follows_a_number_a_recursive_relation_reads() -> Result<()> {
    let (first, last) = (Entity::new()?, Entity::new()?);
    let when = vec![
        premise("chain/next", "entity:", "this", variable("next")),
        premise("chain/value", "natural:", "next", variable("value")),
    ];
    follows(
        rule("chain/value", "natural:", when)?,
        select("chain/value", "natural:")?,
        vec![fact(
            &the!("chain/next"),
            &first,
            Value::Entity(last.clone()),
        )],
        fact(&the!("chain/value"), &last, Value::Float(1.5)),
        &first,
    )
    .await
}
