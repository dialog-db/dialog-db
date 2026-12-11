//! `entity/from` in a rule: the record it derives from is one the rule
//! builds from what it read, and the entity it gives is the one
//! [`record`](crate::formula::entity::record) names. A formula's cell
//! holds a term, so the record is built by an equality with a map
//! pattern and given to the formula as the variable it binds.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::{AttributeStatement, Relation};
use crate::corpus::{Composite, CorpusRelation};
use crate::formula::entity::record;
use crate::query::Application as _;
use crate::query::Output as _;
use crate::rule::DeductiveRuleDescriptor;
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{Cardinality, ConceptQuery, Entity, Match, Parameters, Term, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use serde_json::json;

fn var(name: &str) -> serde_json::Value {
    json!({ "?": { "name": name } })
}

/// A rule reading each item names the invocation of a toggle of it,
/// `{"relation": demo.grocery/toggle, "payload": {"item": ?item}}`, and
/// concludes of that entity which item it toggles: the entity is the one
/// the record of constants names.
#[dialog_common::test]
async fn a_rule_derives_the_entity_a_record_it_builds_names() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let item = Entity::new()?;
    branch
        .transaction()
        .assert(AttributeStatement {
            the: Relation::from("demo.grocery/name".parse::<CorpusRelation>()?),
            of: item.clone(),
            is: Value::String("milk".into()),
            cause: None,
            cardinality: Some(Cardinality::One),
        })
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "item": { "the": "demo.grocery/toggles", "as": "entity:" } } },
        "when": [
            { "assert": { "with": { "name": { "the": "demo.grocery/name", "as": "text:" } } },
              "where": { "this": var("item"), "name": { "?": {} } } },
            { "assert": "==",
              "where": {
                  "this": { "match": { "map": [
                      [{ "text:": "payload" }, { "map": [[{ "text:": "item" }, var("item")]] }],
                      [{ "text:": "relation" }, { "symbol:": "demo.grocery/toggle" }]
                  ] } },
                  "is": var("invocation")
              } },
            { "assert": "entity/from",
              "where": { "of": var("invocation"), "is": var("this") } }
        ]
    }))?;
    let mut registry = RuleRegistry::new();
    registry.register(rule.compile()?)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("item".into(), Term::var("item"));
    let rows = ConceptQuery {
        terms,
        predicate: serde_json::from_value(json!({ "with": {
            "item": { "the": "demo.grocery/toggles", "as": "entity:" }
        }}))?,
    }
    .evaluate(Match::new().seed(), &source)
    .try_vec()
    .await?;
    let expected = record(&Value::Composite(Composite::map([
        (
            Value::String("relation".into()),
            Value::Symbol("demo.grocery/toggle".parse()?),
        ),
        (
            Value::String("payload".into()),
            Value::Composite(Composite::map([(
                Value::String("item".into()),
                Value::Entity(item.clone()),
            )])?),
        ),
    ])?))
    .expect("an entity");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].lookup(&Term::<Any>::var("this"))?.content()?,
        Value::Entity(expected)
    );
    assert_eq!(
        rows[0].lookup(&Term::<Any>::var("item"))?.content()?,
        Value::Entity(item)
    );
    Ok(())
}
