//! A deductive rule's head is a set of writes: several attributes of one
//! entity, or of several entities, concluded from one body, which a
//! query evaluates once however many of the writes it reads.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::AttributeStatement;
use crate::query::Output as _;
use crate::recall::evaluations;
use crate::rule::body::{WRITES_FORMAT, format_of};
use crate::rule::{DeduceDescriptor, DeductiveRule, DeductiveRuleDescriptor};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::{
    Cardinality, ConceptDescriptor, ConceptQuery, Entity, Environment, Match,
    OptionalAttributeQuery, Parameters, Planner, Premise, Proposition, Term, Value, the,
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

/// How many people report to each manager: a write folded by `count`.
fn reports() -> anyhow::Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "with": { "manager": { "the": "org/manager", "as": "entity:" } } },
            "where": { "this": variable("employee"), "manager": variable("manager") }
        }],
        "deduce": [{
            "attribute": { "the": "org/reports", "cardinality": "one" },
            "of": variable("manager"),
            "is": variable("employee"),
            "fold": { "apply": "count" }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// A fold reads every row of a group whatever its reader binds, so a
/// premise that reads a folded relation once a row, as an optional read
/// naming a layer does, has the rule folded once for the query and not
/// once a row.
#[dialog_common::test]
async fn it_folds_a_rule_once_for_a_read_of_each_row() -> anyhow::Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let [ada, grace, linus] = people(&branch, &operator).await?;
    let mut registry = RuleRegistry::new();
    registry.register(reports()?)?;
    let source = TestEnv::new(&branch, &operator, registry);

    let counted: Premise = OptionalAttributeQuery::new(
        Term::from(the!("org/reports")),
        Term::<Entity>::var("who"),
        Term::var("reports"),
        Term::blank(),
        Some(Cardinality::One),
    )
    .with_layer(Term::from("memory:".parse::<Entity>()?))
    .into();
    evaluations::take_folds();
    evaluations::take_folded_rows();
    let rows = Planner::from(vec![read("org/name", "text:", "who", "name")?, counted])
        .plan(&Environment::new())?
        .evaluate(Match::new().seed(), &source)
        .try_vec()
        .await?;
    let folds = evaluations::take_folds();
    let looked_at = evaluations::take_folded_rows();

    let mut found: Vec<(Entity, Option<Value>)> = rows
        .iter()
        .map(|row| {
            Ok((
                Entity::try_from(row.lookup(&Term::var("who"))?.content()?)?,
                row.lookup(&Term::var("reports"))?.as_value().cloned(),
            ))
        })
        .collect::<anyhow::Result<_>>()?;
    found.sort_by_key(|row| row.0.to_string());
    let mut expected = vec![
        (ada, Some(Value::UnsignedInt(1))),
        (grace, Some(Value::UnsignedInt(1))),
        (linus, None),
    ];
    expected.sort_by_key(|row| row.0.to_string());
    assert_eq!(found, expected);
    assert_eq!(folds, 1, "three rows read the count, folded once");
    assert_eq!(
        looked_at, 2,
        "each row reads the folded rows of its own entity, not every manager's"
    );
    Ok(())
}
