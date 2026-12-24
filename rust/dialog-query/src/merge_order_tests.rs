//! A read of a relation some rule derives, with its entity free, is an
//! input of a merge on the entity as a scan of the relation is: its rows
//! leave in the order of the entity's encoding, whatever order the rules
//! made them in. Asked here for every order the entities sort in, by
//! their bytes and by their lengths, which a fold's groups are ordered
//! by first.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::attribute::query::AttributeQuery;
use crate::attribute::{AttributeStatement, Relation};
use crate::query::Output as _;
use crate::recall::evaluations;
use crate::rule::{DeduceDescriptor, DeductiveRule};
use crate::session::RuleRegistry;
use crate::source::test::TestEnv;
use crate::types::Any;
use crate::{
    Cardinality, ConceptDescriptor, ConceptQuery, Entity, Environment, Match,
    OptionalAttributeQuery, Parameters, Planner, Premise, Proposition, Term, Value, the,
};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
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

/// `manages(manager) = employee`, from `org/manager`: the rows of the
/// rule's body are in the order of the employees, not of the managers
/// they are about.
fn manages() -> anyhow::Result<DeductiveRule> {
    let descriptor: DeduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "with": { "manager": { "the": "org/manager", "as": "entity:" } } },
            "where": { "this": variable("employee"), "manager": variable("manager") }
        }],
        "deduce": [{
            "attribute": { "the": "org/manages", "as": "entity:", "cardinality": "many" },
            "of": variable("manager"),
            "is": variable("employee")
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// Ada, Grace and Linus as each of three entities in turn, so that they
/// sort in each of the six orders three can: once with names of one
/// length, and once with names whose lengths order them the other way
/// round from their bytes.
fn orders() -> anyhow::Result<Vec<[Entity; 3]>> {
    let mut orders = Vec::new();
    for names in [["org:a", "org:b", "org:c"], ["org:aaa", "org:bb", "org:c"]] {
        for [ada, grace, linus] in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            orders.push([
                names[ada].parse()?,
                names[grace].parse()?,
                names[linus].parse()?,
            ]);
        }
    }
    Ok(orders)
}

/// What `premises` bind `who` and `what` to, sorted, over three people
/// of whom Ada reports to Grace and Linus to Ada, with `rule` installed
/// and each of `written` stored beside their names and managers.
async fn asked(
    [ada, grace, linus]: &[Entity; 3],
    rule: DeductiveRule,
    written: Vec<AttributeStatement>,
    premises: Vec<Premise>,
) -> anyhow::Result<Vec<(String, Option<Value>)>> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let mut transaction = branch.transaction();
    for (who, name) in [(ada, "Ada"), (grace, "Grace"), (linus, "Linus")] {
        transaction = transaction.assert(AttributeStatement {
            the: the!("org/name"),
            of: who.clone(),
            is: Value::String(name.into()),
            cardinality: None,
        });
    }
    for (who, manager) in [(ada, grace), (linus, ada)] {
        transaction = transaction.assert(AttributeStatement {
            the: the!("org/manager"),
            of: who.clone(),
            is: Value::Entity(manager.clone()),
            cardinality: None,
        });
    }
    for statement in written {
        transaction = transaction.assert(statement);
    }
    transaction.commit().publish().perform(&operator).await?;

    let mut registry = RuleRegistry::new();
    registry.register(rule)?;
    let source = TestEnv::new(&branch, &operator, registry);
    let rows = Planner::from(premises)
        .plan(&Environment::new())?
        .evaluate(Match::new().seed(), &source)
        .try_vec()
        .await?;
    let mut found: Vec<(String, Option<Value>)> = rows
        .iter()
        .map(|row| {
            Ok((
                Entity::try_from(row.lookup(&Term::var("who"))?.content()?)?.to_string(),
                row.lookup(&Term::var("what"))?.as_value().cloned(),
            ))
        })
        .collect::<anyhow::Result<_>>()?;
    found.sort_by_key(|row| format!("{row:?}"));
    Ok(found)
}

/// `expected` sorted as [`asked`] sorts what it finds.
fn sorted(expected: Vec<(&Entity, Option<Value>)>) -> Vec<(String, Option<Value>)> {
    let mut expected: Vec<(String, Option<Value>)> = expected
        .into_iter()
        .map(|(who, what)| (who.to_string(), what))
        .collect();
    expected.sort_by_key(|row| format!("{row:?}"));
    expected
}

/// An attribute premise reading `the` of `?who` into `?what`.
fn attribute(the: Term<Relation>, what: &str, cardinality: Cardinality) -> Premise {
    Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
        the,
        Term::<Entity>::var("who"),
        Term::<Any>::var(what),
        Term::blank(),
        Some(cardinality),
    ))))
}

/// An optional read of a count some rule folds, after a read naming
/// each person, finds every manager's count whatever order the three
/// entities sort in.
#[dialog_common::test]
async fn it_reads_a_fold_of_each_entity_in_every_order() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for people in orders()? {
        let counted: Premise = OptionalAttributeQuery::new(
            Term::from(the!("org/reports")),
            Term::<Entity>::var("who"),
            Term::var("what"),
            Term::blank(),
            Some(Cardinality::One),
        )
        .into();
        let found = asked(
            &people,
            reports()?,
            Vec::new(),
            vec![read("org/name", "text:", "who", "name")?, counted],
        )
        .await?;
        let [ada, grace, linus] = &people;
        let expected = sorted(vec![
            (ada, Some(Value::UnsignedInt(1))),
            (grace, Some(Value::UnsignedInt(1))),
            (linus, None),
        ]);
        if found != expected {
            wrong.push(format!(
                "Ada is {ada}, Grace is {grace}, Linus is {linus}: {found:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// An optional read of what a rule that folds nothing derives, whose
/// body's rows are in the order of another entity than the one they are
/// about, finds each manager's report in every order.
#[dialog_common::test]
async fn it_reads_a_derived_relation_of_each_entity_in_every_order() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for people in orders()? {
        let managed: Premise = OptionalAttributeQuery::new(
            Term::from(the!("org/manages")),
            Term::<Entity>::var("who"),
            Term::var("what"),
            Term::blank(),
            Some(Cardinality::Many),
        )
        .into();
        let found = asked(
            &people,
            manages()?,
            Vec::new(),
            vec![read("org/name", "text:", "who", "name")?, managed],
        )
        .await?;
        let [ada, grace, linus] = &people;
        let expected = sorted(vec![
            (ada, Some(Value::Entity(linus.clone()))),
            (grace, Some(Value::Entity(ada.clone()))),
            (linus, None),
        ]);
        if found != expected {
            wrong.push(format!(
                "Ada is {ada}, Grace is {grace}, Linus is {linus}: {found:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// How many other entities hold a name and a written value of the
/// relation read beside it: enough that neither range's estimate is
/// zero, so two scans of them are balanced and merged.
const FILLER: usize = 400;

/// A name for each of [`FILLER`] entities, and `the` of each as `is`
/// gives it.
fn fillers(
    the: Relation,
    is: impl Fn(&Entity) -> Value,
) -> anyhow::Result<Vec<AttributeStatement>> {
    let mut written = Vec::new();
    for at in 0..FILLER {
        let entity: Entity = format!("id:filler-{at:04}").parse()?;
        written.push(AttributeStatement {
            the: the!("org/name"),
            of: entity.clone(),
            is: Value::String(format!("filler-{at}")),
            cardinality: None,
        });
        written.push(AttributeStatement {
            the: the.clone(),
            is: is(&entity),
            of: entity,
            cardinality: None,
        });
    }
    Ok(written)
}

/// The rows of `found` about one of `people`.
fn about(
    found: Vec<(String, Option<Value>)>,
    people: &[Entity; 3],
) -> Vec<(String, Option<Value>)> {
    found
        .into_iter()
        .filter(|(who, _)| people.iter().any(|person| person.to_string() == *who))
        .collect()
}

/// Two attribute premises over one entity are merged on it where their
/// ranges are of a size. The second reads a relation written for many
/// entities and derived by a rule for the managers, whose rows the
/// rule's body yields in the order of the employees: each manager's
/// report is found in every order.
#[dialog_common::test]
async fn it_joins_a_scan_with_a_derived_relation_in_every_order() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for people in orders()? {
        let [ada, grace, linus] = &people;
        let found = asked(
            &people,
            manages()?,
            fillers(the!("org/manages"), |entity| Value::Entity(entity.clone()))?,
            vec![
                attribute(Term::from(the!("org/name")), "name", Cardinality::One),
                attribute(Term::from(the!("org/manages")), "what", Cardinality::Many),
            ],
        )
        .await?;
        let every = found.len();
        let expected = sorted(vec![
            (ada, Some(Value::Entity(linus.clone()))),
            (grace, Some(Value::Entity(ada.clone()))),
        ]);
        let found = about(found, &people);
        if found != expected || every != FILLER + 2 {
            wrong.push(format!(
                "Ada is {ada}, Grace is {grace}, Linus is {linus}: {found:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// Two attribute premises over one entity, merged on it, the second
/// reading a count written for many entities and folded by a rule for
/// the managers: each manager's count is found in every order.
#[dialog_common::test]
async fn it_joins_a_scan_with_a_fold_in_every_order() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for people in orders()? {
        let [ada, grace, linus] = &people;
        let found = asked(
            &people,
            reports()?,
            fillers(the!("org/reports"), |_| Value::UnsignedInt(7))?,
            vec![
                attribute(Term::from(the!("org/name")), "name", Cardinality::One),
                attribute(Term::from(the!("org/reports")), "what", Cardinality::One),
            ],
        )
        .await?;
        let every = found.len();
        let expected = sorted(vec![
            (ada, Some(Value::UnsignedInt(1))),
            (grace, Some(Value::UnsignedInt(1))),
        ]);
        let found = about(found, &people);
        if found != expected || every != FILLER + 2 {
            wrong.push(format!(
                "Ada is {ada}, Grace is {grace}, Linus is {linus}: {found:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// Two concept reads over one entity, the second of a relation a rule
/// derives, are joined on the entity in every order.
#[dialog_common::test]
async fn it_joins_concept_reads_of_a_derived_relation_in_every_order() -> anyhow::Result<()> {
    let mut wrong = Vec::new();
    for people in orders()? {
        let found = asked(
            &people,
            manages()?,
            Vec::new(),
            vec![
                read("org/name", "text:", "who", "name")?,
                read("org/manages", "entity:", "who", "what")?,
            ],
        )
        .await?;
        let [ada, grace, linus] = &people;
        let expected = sorted(vec![
            (ada, Some(Value::Entity(linus.clone()))),
            (grace, Some(Value::Entity(ada.clone()))),
        ]);
        if found != expected {
            wrong.push(format!(
                "Ada is {ada}, Grace is {grace}, Linus is {linus}: {found:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// Two attribute premises of one entity, named by a constant, sharing
/// their value are merged on the value. The second reads a relation
/// written with many values and derived by a rule whose body yields its
/// rows in the order of another entity: each value both hold is found,
/// in each order the derived values sort in.
#[dialog_common::test]
async fn it_joins_scans_of_one_entity_on_a_derived_value_in_every_order() -> anyhow::Result<()> {
    let rule: DeduceDescriptor = serde_json::from_value(json!({
        "when": [
            {
                "assert": { "with": { "alias": { "the": "org/alias", "as": "text:" } } },
                "where": { "this": variable("source"), "alias": variable("alias") }
            },
            {
                "assert": { "with": { "owner": { "the": "org/owner", "as": "entity:" } } },
                "where": { "this": variable("source"), "owner": variable("owner") }
            }
        ],
        "deduce": [{
            "attribute": { "the": "org/label", "as": "text:", "cardinality": "many" },
            "of": variable("owner"),
            "is": variable("alias")
        }]
    }))?;
    let owner: Entity = "org:owner".parse()?;
    let mut wrong = Vec::new();
    for aliases in [["z1", "z2"], ["z2", "z1"], ["zz", "zaa"], ["zaa", "zz"]] {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let mut transaction = branch.transaction();
        let text = |the: Relation, of: &Entity, is: &str| AttributeStatement {
            the,
            of: of.clone(),
            is: Value::String(is.into()),
            cardinality: Some(Cardinality::Many),
        };
        for at in 0..FILLER {
            let value = format!("filler-{at:04}");
            transaction = transaction
                .assert(text(the!("org/tag"), &owner, &value))
                .assert(text(the!("org/label"), &owner, &value));
        }
        // The first source's alias is the first row of the rule's body.
        for (source, alias) in ["org:a", "org:b"].into_iter().zip(aliases) {
            let source: Entity = source.parse()?;
            transaction = transaction
                .assert(text(the!("org/tag"), &owner, alias))
                .assert(text(the!("org/alias"), &source, alias))
                .assert(AttributeStatement {
                    the: the!("org/owner"),
                    of: source,
                    is: Value::Entity(owner.clone()),
                    cardinality: None,
                });
        }
        transaction.commit().publish().perform(&operator).await?;

        let mut registry = RuleRegistry::new();
        registry.register(rule.clone().compile()?)?;
        let source = TestEnv::new(&branch, &operator, registry);
        let scan = |the: Relation| {
            Premise::Assert(Proposition::Attribute(Box::new(AttributeQuery::new(
                Term::from(the),
                Term::from(owner.clone()),
                Term::<Any>::var("what"),
                Term::blank(),
                Some(Cardinality::Many),
            ))))
        };
        let rows = Planner::from(vec![scan(the!("org/tag")), scan(the!("org/label"))])
            .plan(&Environment::new())?
            .evaluate(Match::new().seed(), &source)
            .try_vec()
            .await?;
        let mut found: Vec<String> = rows
            .iter()
            .map(|row| Ok(format!("{:?}", row.lookup(&Term::var("what"))?.content()?)))
            .collect::<anyhow::Result<_>>()?;
        found.retain(|value| !value.contains("filler"));
        found.sort();
        let mut expected: Vec<String> = aliases
            .iter()
            .map(|alias| format!("{:?}", Value::String((*alias).into())))
            .collect();
        expected.sort();
        if found != expected || rows.len() != FILLER + 2 {
            wrong.push(format!("{aliases:?}: {} rows, {found:?}", rows.len()));
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
    Ok(())
}

/// Only a merge owes its inputs an order. A read of a derived relation
/// that nothing merges, a premise by itself or a concept's read of it,
/// takes its rows as the rules made them and puts nothing in order; the
/// same relation read as an input of a merge is put in order once.
#[dialog_common::test]
async fn it_orders_a_derived_relation_only_for_a_merge() -> anyhow::Result<()> {
    let people: [Entity; 3] = ["org:aaa".parse()?, "org:bb".parse()?, "org:c".parse()?];
    let managed = || -> Premise {
        OptionalAttributeQuery::new(
            Term::from(the!("org/manages")),
            Term::<Entity>::var("who"),
            Term::var("what"),
            Term::blank(),
            Some(Cardinality::Many),
        )
        .into()
    };

    evaluations::take_ordered();
    let alone = asked(
        &people,
        manages()?,
        Vec::new(),
        vec![attribute(
            Term::from(the!("org/manages")),
            "what",
            Cardinality::Many,
        )],
    )
    .await?;
    assert_eq!(alone.len(), 2, "each manager's report");
    assert_eq!(evaluations::take_ordered(), 0, "a premise by itself");

    let concept = asked(
        &people,
        manages()?,
        Vec::new(),
        vec![read("org/manages", "entity:", "who", "what")?],
    )
    .await?;
    assert_eq!(concept.len(), 2);
    assert_eq!(evaluations::take_ordered(), 0, "a concept's read");

    let merged = asked(
        &people,
        manages()?,
        Vec::new(),
        vec![read("org/name", "text:", "who", "name")?, managed()],
    )
    .await?;
    assert_eq!(merged.len(), 3, "each person, with a report or none");
    assert_eq!(evaluations::take_ordered(), 1, "the input of a merge");
    Ok(())
}
