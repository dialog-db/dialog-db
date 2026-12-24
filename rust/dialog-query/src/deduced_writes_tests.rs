//! A deductive rule's head is a set of writes: several attributes of one
//! entity, or of several entities, concluded from one body, which a
//! query evaluates once however many of the writes it reads.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::AttributeStatement;
use crate::constraint::{Constraint, Equality};
use crate::formula::Formula as _;
use crate::formula::entity::FromRecord;
use crate::formula::query::FormulaQuery;
use crate::pattern::Pattern;
use crate::query::Output as _;
use crate::recall::evaluations;
use crate::rule::body::{WRITES_FORMAT, format_of};
use crate::rule::{DeduceDescriptor, DeductiveRule, DeductiveRuleDescriptor};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{
    ConceptDescriptor, ConceptQuery, Entity, Environment, Match, Parameters, Planner, Premise,
    Proposition, Term, Value, the,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, Session};
use dialog_repository::Branch;
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Value as Json, json};

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// A read of `the` as a concept of one field, `value`, with `this` and
/// the value bound to the variables named.
fn read(the: &str, kind: &str, this: &str, value: &str) -> anyhow::Result<Premise> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({
        "with": { "value": { "the": the, "as": kind } }
    }))?;
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var(this));
    terms.insert("value".into(), Term::var(value));
    Ok(Premise::Assert(Proposition::Concept(ConceptQuery {
        terms,
        predicate,
    })))
}

/// Ada reports to Grace, and Linus to Ada: each person's name and
/// title, and their manager.
async fn people(
    branch: &Branch,
    operator: &Peer<VolatileSpace, Session>,
) -> anyhow::Result<[Entity; 3]> {
    let ada = Entity::new()?;
    let grace = Entity::new()?;
    let linus = Entity::new()?;
    let mut transaction = branch.transaction();
    for (who, name, title) in [
        (&ada, "Ada", "engineer"),
        (&grace, "Grace", "admiral"),
        (&linus, "Linus", "engineer"),
    ] {
        for (the, is) in [(the!("org/name"), name), (the!("org/title"), title)] {
            transaction = transaction.assert(AttributeStatement {
                the,
                of: who.clone(),
                is: Value::String(is.into()),
                cardinality: None,
            });
        }
    }
    for (who, manager) in [(&ada, &grace), (&linus, &ada)] {
        transaction = transaction.assert(AttributeStatement {
            the: the!("org/manager"),
            of: who.clone(),
            is: Value::Entity(manager.clone()),
            cardinality: None,
        });
    }
    transaction.commit().publish().perform(operator).await?;
    Ok([ada, grace, linus])
}

/// The rows `premises` find on `source`, and how many times a rule's body
/// was evaluated to find them. Every evaluation is one query with one
/// memo, as a query against a branch is.
async fn evaluated(
    source: &TestEnv<'_>,
    premises: Vec<Premise>,
) -> anyhow::Result<(Vec<Match>, usize)> {
    evaluations::take();
    let rows = Planner::from(premises)
        .plan(&Environment::new())?
        .evaluate(Match::new().seed(), source)
        .try_vec()
        .await?;
    Ok((rows, evaluations::take()))
}

/// A rule concluding two attributes of one entity is one rule, stored as
/// a set of writes, and a query reading both evaluates its body once.
#[dialog_common::test]
async fn it_evaluates_a_rule_of_two_attributes_once_per_query() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let [ada, _, linus] = people(&branch, &operator).await?;
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": {
            "name": { "the": "org.employee/name", "as": "text:" },
            "role": { "the": "org.employee/role", "as": "text:" }
        } },
        "when": [
            {
                "assert": { "with": { "title": { "the": "org/title", "as": "text:" } } },
                "where": { "this": variable("this"), "title": json!("engineer") }
            },
            {
                "assert": { "with": { "name": { "the": "org/name", "as": "text:" } } },
                "where": { "this": variable("this"), "name": variable("name") }
            },
            {
                "assert": { "with": { "title": { "the": "org/title", "as": "text:" } } },
                "where": { "this": variable("this"), "title": variable("role") }
            }
        ]
    }))?;
    let rule = descriptor.compile()?;
    assert!(rule.is_shaped());
    assert_eq!(rule.writes().map(|writes| writes.len()), Some(2));
    assert_eq!(format_of(&rule.encode()), Some(WRITES_FORMAT));
    let stored = DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)?;
    assert_eq!(stored.this(), rule.this());

    let mut registry = RuleRegistry::new();
    registry.register(stored)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let mut terms = Parameters::new();
    for name in ["this", "name", "role"] {
        terms.insert(name.into(), Term::var(name));
    }
    let query = ConceptQuery {
        terms,
        predicate: rule.conclusion().clone(),
    };
    let (rows, evaluations) =
        evaluated(&source, vec![Premise::Assert(Proposition::Concept(query))]).await?;
    let mut found: Vec<(Entity, Value, Value)> = rows
        .iter()
        .map(|row| {
            Ok((
                Entity::try_from(row.lookup(&Term::var("this"))?.content()?)?,
                row.lookup(&Term::var("name"))?.content()?,
                row.lookup(&Term::var("role"))?.content()?,
            ))
        })
        .collect::<anyhow::Result<_>>()?;
    found.sort_by_key(|row| row.1.identity_key());
    assert_eq!(
        found,
        vec![
            (
                ada,
                Value::String("Ada".into()),
                Value::String("engineer".into())
            ),
            (
                linus,
                Value::String("Linus".into()),
                Value::String("engineer".into())
            ),
        ]
    );
    assert_eq!(
        evaluations, 1,
        "the body is evaluated once for both attributes"
    );
    Ok(())
}

/// `reports-to(employee) = manager` and `manages(manager) = employee`,
/// both from `org/manager`: one body, two writes about two entities.
fn reporting() -> anyhow::Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "with": { "manager": { "the": "org/manager", "as": "entity:" } } },
            "where": { "this": variable("employee"), "manager": variable("manager") }
        }],
        "deduce": [
            {
                "attribute": { "the": "org/reports-to", "as": "entity:" },
                "of": variable("employee"),
                "is": variable("manager")
            },
            {
                "attribute": { "the": "org/manages", "as": "entity:", "cardinality": "many" },
                "of": variable("manager"),
                "is": variable("employee")
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// A rule concluding of two entities from one body is one stored rule,
/// derives both, and a query reading both writes evaluates its body once.
#[dialog_common::test]
async fn it_evaluates_a_rule_of_two_entities_once_per_query() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let [ada, grace, linus] = people(&branch, &operator).await?;
    let rule = reporting()?;
    assert!(!rule.is_shaped(), "no concept's head");
    assert_eq!(format_of(&rule.encode()), Some(WRITES_FORMAT));
    let stored = DeductiveRule::decode(&rule.encode()).map_err(anyhow::Error::msg)?;
    assert_eq!(stored.this(), rule.this());

    let mut registry = RuleRegistry::new();
    registry.register(stored)?;

    // Each write is derived.
    let source = TestEnv::new(&branch, &operator, registry.clone());
    let (rows, _) = evaluated(
        &source,
        vec![read("org/reports-to", "entity:", "who", "boss")?],
    )
    .await?;
    let mut reports: Vec<(Value, Value)> = rows
        .iter()
        .map(|row| {
            Ok((
                row.lookup(&Term::var("who"))?.content()?,
                row.lookup(&Term::var("boss"))?.content()?,
            ))
        })
        .collect::<anyhow::Result<_>>()?;
    reports.sort_by_key(|row| row.0.identity_key());
    let mut expected = vec![
        (Value::Entity(ada.clone()), Value::Entity(grace.clone())),
        (Value::Entity(linus.clone()), Value::Entity(ada.clone())),
    ];
    expected.sort_by_key(|row| row.0.identity_key());
    assert_eq!(reports, expected);

    let source = TestEnv::new(&branch, &operator, registry.clone());
    let (rows, _) = evaluated(
        &source,
        vec![read("org/manages", "entity:", "boss", "who")?],
    )
    .await?;
    let mut manages: Vec<(Value, Value)> = rows
        .iter()
        .map(|row| {
            Ok((
                row.lookup(&Term::var("who"))?.content()?,
                row.lookup(&Term::var("boss"))?.content()?,
            ))
        })
        .collect::<anyhow::Result<_>>()?;
    manages.sort_by_key(|row| row.0.identity_key());
    assert_eq!(manages, expected, "the second write, about the manager");

    // One query reading both writes: who reports to someone they
    // manage back, joined across the two entities.
    let source = TestEnv::new(&branch, &operator, registry);
    let (rows, evaluations) = evaluated(
        &source,
        vec![
            read("org/reports-to", "entity:", "who", "boss")?,
            read("org/manages", "entity:", "boss", "report")?,
        ],
    )
    .await?;
    assert_eq!(rows.len(), 2, "each report is among their manager's");
    assert_eq!(evaluations, 1, "the body is evaluated once for both writes");
    Ok(())
}

/// `org/reports-to(employee) = manager` and `org.report/of(report) =
/// employee`, where `report` is the entity the record of the employee
/// names: two writes, the second about an entity named after the first's.
fn filing() -> anyhow::Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [
            {
                "assert": { "with": { "manager": { "the": "org/manager", "as": "entity:" } } },
                "where": { "this": variable("employee"), "manager": variable("manager") }
            },
            {
                "assert": "==",
                "where": {
                    "this": { "match": { "map": [
                        [{ "text:": "employee" }, variable("employee")]
                    ] } },
                    "is": variable("filed")
                }
            },
            {
                "assert": "entity/from",
                "where": { "of": variable("filed"), "is": variable("report") }
            }
        ],
        "deduce": [
            {
                "attribute": { "the": "org/reports-to", "as": "entity:" },
                "of": variable("employee"),
                "is": variable("manager")
            },
            {
                "attribute": { "the": "org.report/of", "as": "entity:" },
                "of": variable("report"),
                "is": variable("employee")
            }
        ]
    }))?;
    Ok(descriptor.compile()?)
}

/// A read of a fact about an entity a rule names after another one finds
/// the rows computed for that other one: the body is evaluated once for
/// each employee, and not once more, over every employee, for each report.
#[dialog_common::test]
async fn it_finds_an_entity_named_after_another_in_the_others_rows() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let [ada, grace, linus] = people(&branch, &operator).await?;
    let mut registry = RuleRegistry::new();
    registry.register(filing()?)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let premises = |who: &Entity| -> anyhow::Result<Vec<Premise>> {
        let bound = Constraint::Equality(Equality::new(
            Term::<Any>::var("who"),
            Term::<Any>::Constant(Value::Entity(who.clone())),
        ));
        let who = Pattern::from(Term::<Any>::var("who"));
        let filed = Pattern::map([("employee".to_string(), who)])?.is(Term::<Any>::var("filed"));
        let mut named = Parameters::new();
        named.insert("of".into(), Term::var("filed"));
        named.insert("is".into(), Term::var("report"));
        let named = FormulaQuery::EntityFrom(FromRecord::apply(named)?);
        Ok(vec![
            Premise::Assert(Proposition::Constraint(bound)),
            read("org/reports-to", "entity:", "who", "boss")?,
            filed,
            Premise::Assert(Proposition::Formula(named)),
            read("org.report/of", "entity:", "report", "found")?,
        ])
    };
    for (who, boss) in [(&ada, &grace), (&linus, &ada)] {
        let (rows, evaluations) = evaluated(&source, premises(who)?).await?;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].lookup(&Term::<Any>::var("boss"))?.content()?,
            Value::Entity(boss.clone())
        );
        assert_eq!(
            rows[0].lookup(&Term::<Any>::var("found"))?.content()?,
            Value::Entity(who.clone())
        );
        assert_eq!(evaluations, 1, "the report is in the employee's rows");
    }
    let (rows, _) = evaluated(&source, premises(&grace)?).await?;
    assert!(rows.is_empty(), "Grace reports to nobody");
    Ok(())
}
